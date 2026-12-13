using System.Security.Cryptography;
using System.Text.Json;
using DotCelery.Core.DeadLetter;
using DotCelery.Core.Exceptions;
using DotCelery.Core.Models;
using DotCelery.Core.Serialization;
using DotCelery.Core.Signals;
using DotCelery.Worker.Registry;
using Microsoft.Extensions.Logging;

namespace DotCelery.Worker.Execution;

public sealed partial class TaskExecutor
{
    // Match the exact task, arguments, attempt and callbacks. An ID alone can be reused by a
    // caller. A completed publication clears the key so explicit dead-letter retries still run.
    private static string DeliveryKey(TaskMessage message) =>
        Convert.ToHexStringLower(
            SHA256.HashData(
                JsonSerializer.SerializeToUtf8Bytes(
                    message,
                    DotCeleryJsonContext.Default.TaskMessage
                )
            )
        );

    private async ValueTask<TaskResult> RecordAndNotifyAsync(
        TaskMessage message,
        TaskResult result,
        CancellationToken cancellationToken,
        object? output = null,
        Exception? error = null
    )
    {
        var pending = result with
        {
            PendingDelivery = DeliveryKey(message),
            Result = message.StoreResult ? result.Result : null,
            SignalsPublished = false,
            FollowUpsPublished = result.State switch
            {
                TaskState.Success => message.Chain is not { Count: > 0 } && message.Link is null,
                TaskState.Failure => message.LinkError is null,
                _ => true,
            },
        };
        await RecordOutcomeAsync(pending, cancellationToken).ConfigureAwait(false);
        return await PublishOutcomeSignalsAsync(
                message,
                pending,
                cancellationToken,
                message.StoreResult ? output : null,
                error
            )
            .ConfigureAwait(false);
    }

    private async ValueTask<TaskResult> ResumeOutcomeAsync(
        TaskMessage message,
        TaskResult original,
        Type? outputType,
        CancellationToken cancellationToken
    )
    {
        if (!original.SignalsPublished)
        {
            var output =
                original.State == TaskState.Success
                && original.Result is not null
                && outputType is not null
                    ? _serializer.Deserialize(original.Result, outputType)
                    : null;
            original = await PublishOutcomeSignalsAsync(
                    message,
                    original,
                    cancellationToken,
                    output
                )
                .ConfigureAwait(false);
        }
        return original with { IsDuplicate = true };
    }

    private Exception SignalException(Exception? error, TaskResult result) =>
        error is not null && _signalDispatcher is not QueuedTaskSignalDispatcher
            ? error
            : new TaskExecutionException(result.Exception?.Message ?? string.Empty);

    private async ValueTask<TaskResult> PublishOutcomeSignalsAsync(
        TaskMessage message,
        TaskResult outcome,
        CancellationToken cancellationToken,
        object? output = null,
        Exception? error = null
    )
    {
        await DispatchOutcomeSignalsAsync(message, outcome, cancellationToken, output, error)
            .ConfigureAwait(false);
        var published = outcome with
        {
            SignalsPublished = true,
            PendingDelivery =
                outcome.State == TaskState.Retry || !outcome.FollowUpsPublished
                    ? outcome.PendingDelivery
                    : null,
            IsDuplicate = false,
        };
        await RecordOutcomeAsync(published, cancellationToken).ConfigureAwait(false);
        return published;
    }

    private async ValueTask DispatchOutcomeSignalsAsync(
        TaskMessage message,
        TaskResult outcome,
        CancellationToken cancellationToken,
        object? output = null,
        Exception? error = null
    )
    {
        // Only the last step is indexed as a chord member. Earlier steps keep their own
        // signal identity but settle that member if the chain stops.
        var memberId =
            message.BatchId is not null && message.Chain is { Count: > 0 } steps
                ? steps[^1].TaskId
                : null;
        switch (outcome.State)
        {
            case TaskState.Success:
                await _signalDispatcher
                    .DispatchAsync(
                        new TaskSuccessSignal
                        {
                            TaskId = message.Id,
                            TaskName = message.Task,
                            Timestamp = outcome.CompletedAt,
                            Result = output,
                            Duration = outcome.Duration,
                            Worker = outcome.Worker,
                        },
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                break;
            case TaskState.Retry:
                await _signalDispatcher
                    .DispatchAsync(
                        new TaskRetrySignal
                        {
                            TaskId = message.Id,
                            TaskName = message.Task,
                            Timestamp = outcome.CompletedAt,
                            Exception = SignalException(error, outcome),
                            RetryCount = outcome.Retries,
                            Countdown = outcome.RetryAfter,
                            Worker = outcome.Worker,
                        },
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                break;
            case TaskState.Failure:
                await _signalDispatcher
                    .DispatchAsync(
                        new TaskFailureSignal
                        {
                            TaskId = message.Id,
                            BatchMemberId = memberId,
                            TaskName = message.Task,
                            Timestamp = outcome.CompletedAt,
                            Exception = SignalException(error, outcome),
                            RetryCount = outcome.Retries,
                            Duration = outcome.Duration,
                            Worker = outcome.Worker,
                        },
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                break;
            case TaskState.Rejected:
                await _signalDispatcher
                    .DispatchAsync(
                        new TaskRejectedSignal
                        {
                            TaskId = message.Id,
                            BatchMemberId = memberId,
                            TaskName = message.Task,
                            Timestamp = outcome.CompletedAt,
                            Reason = outcome.Exception?.Message ?? string.Empty,
                            Worker = outcome.Worker,
                        },
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                break;
            case TaskState.Revoked:
                await _signalDispatcher
                    .DispatchAsync(
                        new TaskRevokedSignal
                        {
                            TaskId = message.Id,
                            BatchMemberId = memberId,
                            TaskName = message.Task,
                            Timestamp = outcome.CompletedAt,
                            Terminated = outcome.Terminated,
                            Worker = outcome.Worker,
                        },
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                break;
            default:
                throw new InvalidOperationException(
                    "Only terminal and retry outcomes can be resumed."
                );
        }

        await _signalDispatcher
            .DispatchAsync(
                new TaskPostRunSignal
                {
                    TaskId = message.Id,
                    TaskName = message.Task,
                    Timestamp = outcome.CompletedAt,
                    State = outcome.State,
                    Duration = outcome.Duration,
                    Result = output,
                    Worker = outcome.Worker,
                },
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    // Only validated deliveries reach this path. Use the backend's guarded state update to
    // preserve a prior success. Untracked expired deliveries have no client waiting for them.
    internal async Task RejectUndeliverableAsync(
        TaskMessage message,
        string worker,
        DeadLetterReason reason,
        CancellationToken cancellationToken
    )
    {
        if (
            reason == DeadLetterReason.Expired
            && message.BatchId is null
            && await _resultBackend
                .GetStateAsync(message.Id, cancellationToken)
                .ConfigureAwait(false)
                is null
        )
            return;

        await _resultBackend
            .UpdateStateAsync(message.Id, TaskState.Rejected, cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        if (
            await _resultBackend.GetStateAsync(message.Id, cancellationToken).ConfigureAwait(false)
            != TaskState.Rejected
        )
            return;
        await DispatchOutcomeSignalsAsync(
                message,
                new TaskResult
                {
                    TaskId = message.Id,
                    State = TaskState.Rejected,
                    Exception = new TaskExceptionInfo
                    {
                        Type = nameof(RejectException),
                        Message = reason.ToString(),
                    },
                    CompletedAt = _timeProvider.GetUtcNow(),
                    Duration = TimeSpan.Zero,
                    Worker = worker,
                },
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal ValueTask CheckpointChainAsync(
        TaskResult result,
        CancellationToken cancellationToken
    ) =>
        RecordOutcomeAsync(
            result with
            {
                ChainPublished = true,
                IsDuplicate = false,
            },
            cancellationToken
        );

    // Publication is at least once. Redelivery before this checkpoint reuses the continuation ID.
    internal ValueTask CompleteFollowUpsAsync(
        TaskResult result,
        CancellationToken cancellationToken
    ) =>
        RecordOutcomeAsync(
            result with
            {
                FollowUpsPublished = true,
                PendingDelivery = null,
                IsDuplicate = false,
            },
            cancellationToken
        );

    private ValueTask<TaskResult> RecordRejectedAsync(
        TaskMessage message,
        Exception exception,
        DateTimeOffset startTime,
        string? workerName,
        CancellationToken cancellationToken
    ) =>
        RecordAndNotifyAsync(
            message,
            new TaskResult
            {
                TaskId = message.Id,
                State = TaskState.Rejected,
                Exception = ResultExceptionCapture.Capture(exception, _options, _logger),
                CompletedAt = _timeProvider.GetUtcNow(),
                Duration = _timeProvider.GetUtcNow() - startTime,
                Retries = message.Retries,
                Worker = workerName,
            },
            cancellationToken
        );

    private ValueTask<TaskResult> CreateRevokedResultAsync(
        TaskMessage message,
        string? workerName,
        DateTimeOffset startTime,
        bool terminated,
        CancellationToken cancellationToken
    ) =>
        RecordAndNotifyAsync(
            message,
            new TaskResult
            {
                TaskId = message.Id,
                State = TaskState.Revoked,
                CompletedAt = _timeProvider.GetUtcNow(),
                Duration = _timeProvider.GetUtcNow() - startTime,
                Retries = message.Retries,
                Worker = workerName,
                Terminated = terminated,
            },
            cancellationToken
        );

    private ValueTask RecordOutcomeAsync(TaskResult result, CancellationToken cancellationToken) =>
        _outcomes is null
            ? _resultBackend.StoreResultAsync(result, cancellationToken: cancellationToken)
            : _outcomes.RecordAsync(result, cancellationToken);

    private async Task<TaskResult?> CheckRateLimitAsync(
        TaskMessage message,
        TaskRegistration registration,
        CancellationToken cancellationToken
    )
    {
        var policy = registration.RateLimitPolicy!;
        var resourceKey = policy.ResourceKey ?? message.Task;

        var lease = await _rateLimiter!
            .TryAcquireAsync(resourceKey, policy, cancellationToken)
            .ConfigureAwait(false);

        if (lease.IsAcquired)
        {
            _logger.LogDebug(
                "Rate limit acquired for task {TaskId}: {Remaining} remaining",
                message.Id,
                lease.Remaining
            );
            return null;
        }

        _logger.LogInformation(
            "Task {TaskId} rate limited, retry after {RetryAfter}",
            message.Id,
            lease.RetryAfter
        );

        // Return a rate-limited result (don't persist - task will be requeued and executed later)
        // The state will be persisted when the task actually executes
        // Set DoNotIncrementRetries because the task never executed - rate limit retries shouldn't count
        return new TaskResult
        {
            TaskId = message.Id,
            State = TaskState.Retry,
            RetryAfter = _options.RateLimitRequeueDelay ?? lease.RetryAfter,
            CompletedAt = _timeProvider.GetUtcNow(),
            Duration = TimeSpan.Zero,
            Retries = message.Retries,
            Worker = null,
            DoNotIncrementRetries = true,
        };
    }
}
