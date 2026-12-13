namespace DotCelery.Tests.Unit.Worker;

using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using DotCelery.Backend.InMemory.Storage;
using DotCelery.Core.Abstractions;
using DotCelery.Core.Canvas;
using DotCelery.Core.DeadLetter;
using DotCelery.Core.Exceptions;
using DotCelery.Core.Models;
using DotCelery.Core.Resilience;
using DotCelery.Core.Security;
using DotCelery.Core.Serialization;
using DotCelery.Core.Signals;
using DotCelery.Core.Storage.Stores;
using DotCelery.Worker;
using DotCelery.Worker.DeadLetter;
using DotCelery.Worker.Execution;
using DotCelery.Worker.Filters;
using DotCelery.Worker.Registry;
using DotCelery.Worker.Resilience;
using DotCelery.Worker.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using NSubstitute;

/// <summary>
/// Tests for how the worker settles broker messages after failures and during shutdown.
/// </summary>
public sealed class CeleryWorkerServiceTests : IAsyncDisposable
{
    private static readonly TimeSpan WaitTimeout = TimeSpan.FromSeconds(10);

    private readonly RecordingBroker _broker = new();
    private readonly FaultyResultBackend _backend = new();
    private readonly TaskGate _gate = new();
    private readonly InboxStore _inbox = new InboxStore(new InMemoryStorageProvider());
    private readonly ServiceProvider _serviceProvider;
    private readonly DeadLetterStore _deadLetters;
    private readonly JsonMessageSerializer _serializer = new();
    private readonly ITaskSignalDispatcher _signals = Substitute.For<ITaskSignalDispatcher>();
    private CeleryWorkerService? _worker;

    public CeleryWorkerServiceTests()
    {
        _deadLetters = new DeadLetterStore(new InMemoryStorageProvider(), _broker, _serializer);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(_gate);
        services.AddSingleton<IInboxStore>(_inbox);
        services.AddTransient<InboxDeduplicationFilter>();
        services.AddTransient<EchoTask>();
        services.AddTransient<BlockingTask>();
        services.AddTransient<RetryingTask>();
        services.AddTransient<BrokenTask>();
        services.AddTransient<BackoffTask>();
        services.AddTransient<RejectingTask>();
        _serviceProvider = services.BuildServiceProvider();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PermanentPayloadRefusal_IsDeadLetteredWithoutRedelivery(bool allowlist)
    {
        var serializer = new JsonMessageSerializer(
            null,
            new JsonMessageSerializerOptions
            {
                EnforceDeserializationTypeAllowlist = allowlist,
                Context = allowlist ? null : DotCeleryJsonContext.Default,
            }
        );
        var worker = CreateWorker(serializer: serializer);
        _broker.Enqueue(CreateMessage("disallowed-type", EchoTask.TaskName));
        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("ack:disallowed-type"));
        await worker.StopAsync(CancellationToken.None);
        var deadLetter = Assert.Single(await ReadDeadLettersAsync());
        Assert.Equal(DeadLetterReason.Rejected, deadLetter.Reason);
        Assert.Contains(
            allowlist ? "is not allowed" : "is not registered",
            (await _backend.GetResultAsync("disallowed-type"))!.Exception!.Message
        );
        Assert.Equal(TaskState.Rejected, (await _backend.GetResultAsync("disallowed-type"))?.State);
        Assert.False(_broker.HasEvent("requeue:disallowed-type"));
    }

    [Theory]
    [InlineData("expired")]
    [InlineData("unknown")]
    [InlineData("rejected")]
    public async Task DeadLetterFailure_RequeuesWithoutAcknowledgingOrDiscarding(string kind)
    {
        var store = Substitute.For<IDeadLetterStore>();
#pragma warning disable CA2012 // NSubstitute consumes the configured ValueTask.
        store
            .StoreAsync(Arg.Any<DeadLetterMessage>(), Arg.Any<CancellationToken>())
            .Returns(_ => ValueTask.FromException(new IOException("DLQ unavailable")));
#pragma warning restore CA2012
        var handler = new DeadLetterHandler(
            _serializer,
            Options.Create(new DeadLetterOptions()),
            NullLogger<DeadLetterHandler>.Instance,
            store
        );
        var worker = CreateWorker(deadLetterHandler: handler);
        var message = CreateMessage(
            "t1",
            kind == "unknown" ? "missing.task" : RejectingTask.TaskName
        );
        if (kind == "expired")
            message = message with { Expires = DateTimeOffset.UtcNow.AddMinutes(-1) };
        _broker.Enqueue(message);
        _broker.Enqueue(CreateMessage("t2", EchoTask.TaskName));
        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("requeue:t1") && _broker.HasEvent("ack:t2"));
        await worker.StopAsync(CancellationToken.None);
        Assert.False(_broker.HasEvent("ack:t1"));
        Assert.False(_broker.HasEvent("reject:t1"));
    }

    [Fact]
    public async Task FollowUpCheckpointFailure_RequeuesTheDeliveryAndPreservesTheSuccessfulOutcome()
    {
        _backend.FailFollowUpCheckpoints = true;
        var message = CreateMessage("checkpoint", EchoTask.TaskName) with
        {
            Chain =
            [
                new ChainStep
                {
                    TaskId = "next",
                    Signature = new Signature { TaskName = EchoTask.TaskName },
                },
            ],
        };
        var worker = CreateWorker(inboxDeduplication: true);
        _broker.Enqueue(message);
        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("requeue:checkpoint"));

        Assert.False(_broker.HasEvent("ack:checkpoint"));
        Assert.True(await _inbox.IsProcessedAsync(message.Id));
        var stored = await _backend.GetResultAsync(message.Id);
        Assert.NotNull(stored);
        Assert.Equal(TaskState.Success, stored.State);
        Assert.False(stored.FollowUpsPublished);
        Assert.Equal("next", Assert.Single(_broker.Published).Id);

        // A crash between publishing and checkpointing can repeat the publication.
        // The continuation ID must remain stable for downstream deduplication.
        _backend.FailFollowUpCheckpoints = false;
        _broker.Enqueue(message);
        await WaitForAsync(() => _broker.HasEvent("ack:checkpoint"));
        await worker.StopAsync(CancellationToken.None);
        Assert.Equal(["next", "next"], _broker.Published.Select(m => m.Id));
        Assert.True((await _inbox.GetOutcomeAsync(message.Id))!.FollowUpsPublished);
        await _signals
            .Received(1)
            .DispatchAsync(Arg.Any<TaskPreRunSignal>(), Arg.Any<CancellationToken>());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task DuplicateDelivery_ResumesOnlyAnUnfinishedContinuation(bool followUpsPublished)
    {
        var message = CreateMessage("duplicate", EchoTask.TaskName) with
        {
            Chain =
            [
                new ChainStep
                {
                    TaskId = "next",
                    Signature = new Signature { TaskName = EchoTask.TaskName },
                },
            ],
        };
        var original = new TaskResult
        {
            TaskId = message.Id,
            State = TaskState.Success,
            Result = _serializer.Serialize(new TestInput { Value = 999 }),
            CompletedAt = DateTimeOffset.UtcNow.AddMinutes(-1),
            Duration = TimeSpan.FromSeconds(2),
            Worker = "original-worker",
            FollowUpsPublished = followUpsPublished,
            SignalsPublished = true,
        };
        await _backend.StoreResultAsync(original);
        await _inbox.MarkProcessedAsync(message.Id);
        var writesBefore = _backend.AttemptedStores.Count;
        var worker = CreateWorker(inboxDeduplication: true);
        _broker.Enqueue(message);
        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("ack:duplicate"));
        await worker.StopAsync(CancellationToken.None);

        var stored = await _backend.GetResultAsync(message.Id);
        Assert.NotNull(stored);
        Assert.Equal(original.Result, stored.Result);
        Assert.Equal(original.CompletedAt, stored.CompletedAt);
        await _signals
            .DidNotReceive()
            .DispatchAsync(Arg.Any<TaskPreRunSignal>(), Arg.Any<CancellationToken>());
        await _signals
            .DidNotReceive()
            .DispatchAsync(Arg.Any<TaskSuccessSignal>(), Arg.Any<CancellationToken>());
        Assert.Equal(original.Worker, stored.Worker);
        Assert.True(stored.FollowUpsPublished);
        Assert.Equal(writesBefore + (followUpsPublished ? 0 : 1), _backend.AttemptedStores.Count);
        if (followUpsPublished)
            Assert.Empty(_broker.Published);
        else
        {
            var published = Assert.Single(_broker.Published);
            Assert.Equal("next", published.Id);
            Assert.Equal(original.Result, published.Args);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task FollowUp_PreservesTenantAndPartition(bool chain)
    {
        var followUp = new Signature { TaskName = EchoTask.TaskName };
        var original = CreateMessage("t1", EchoTask.TaskName) with
        {
            TenantId = "tenant-a",
            PartitionKey = "account-42",
            Chain = chain ? [new ChainStep { TaskId = "step-2", Signature = followUp }] : null,
            Link = chain ? null : followUp,
        };
        var worker = CreateWorker();
        _broker.Enqueue(original);
        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("ack:t1"));
        await worker.StopAsync(CancellationToken.None);
        var published = Assert.Single(_broker.Published);
        Assert.Equal("tenant-a", published.TenantId);
        Assert.Equal("account-42", published.PartitionKey);
        Assert.True(_broker.IndexOf($"publish:{published.Id}") < _broker.IndexOf("ack:t1"));
    }

    [Fact]
    public async Task ExpiredMessage_IsDeadLetteredAndAcknowledged()
    {
        var worker = CreateWorker();
        _broker.Enqueue(
            CreateMessage("t1", EchoTask.TaskName) with
            {
                Expires = DateTimeOffset.UtcNow.AddMinutes(-1),
            }
        );

        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("ack:t1"));
        await worker.StopAsync(CancellationToken.None);

        var deadLetter = Assert.Single(await ReadDeadLettersAsync());
        Assert.Equal("t1", deadLetter.TaskId);
        Assert.Equal(DeadLetterReason.Expired, deadLetter.Reason);
        Assert.Null(await _backend.GetResultAsync("t1"));
    }

    [Fact]
    public async Task RejectedMessage_IsDeadLettered()
    {
        var worker = CreateWorker();
        _broker.Enqueue(CreateMessage("t1", RejectingTask.TaskName));

        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("ack:t1"));
        await worker.StopAsync(CancellationToken.None);

        var deadLetter = Assert.Single(await ReadDeadLettersAsync());
        Assert.Equal("t1", deadLetter.TaskId);
        Assert.Equal(DeadLetterReason.Rejected, deadLetter.Reason);
        Assert.Equal(TaskState.Rejected, (await _backend.GetResultAsync("t1"))?.State);
    }

    [Fact]
    public async Task BackendFailureBeforeExecution_ReturnsMessageToBroker()
    {
        _backend.FailStateUpdates = true;
        var worker = CreateWorker();
        _broker.Enqueue(CreateMessage("t1", EchoTask.TaskName));

        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("requeue:t1"));
        await worker.StopAsync(CancellationToken.None);

        Assert.False(_broker.HasEvent("reject:t1"));
        Assert.False(_broker.HasEvent("ack:t1"));
    }

    [Fact]
    public async Task ResultStoreFailureAfterSuccess_ReturnsMessageWithoutRecordingFailure()
    {
        _backend.FailResultStores = true;
        var worker = CreateWorker();
        _broker.Enqueue(CreateMessage("t1", EchoTask.TaskName));

        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("requeue:t1"));
        await worker.StopAsync(CancellationToken.None);

        Assert.False(_broker.HasEvent("ack:t1"));
        Assert.DoesNotContain(_backend.AttemptedStores, r => r.State == TaskState.Failure);
    }

    [Fact]
    public async Task UnknownTask_IsRejectedWithoutRequeue()
    {
        var worker = CreateWorker();
        _broker.Enqueue(CreateMessage("t1", "not.registered"));

        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("reject:t1"));
        await worker.StopAsync(CancellationToken.None);

        Assert.False(_broker.HasEvent("requeue:t1"));
    }

    [Fact]
    public async Task RetryPublishFailure_ReturnsOriginalMessageToBroker()
    {
        _broker.FailPublish = true;
        var worker = CreateWorker();
        _broker.Enqueue(CreateMessage("t1", RetryingTask.TaskName));

        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("requeue:t1"));
        await worker.StopAsync(CancellationToken.None);

        Assert.False(_broker.HasEvent("ack:t1"));
    }

    [Fact]
    public async Task AckFailure_DoesNotStopProcessing()
    {
        _broker.FailAckFor = "t1";
        var worker = CreateWorker();
        _broker.Enqueue(CreateMessage("t1", EchoTask.TaskName));
        _broker.Enqueue(CreateMessage("t2", EchoTask.TaskName));

        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("ack:t2"));
        await worker.StopAsync(CancellationToken.None);

        Assert.True(_broker.HasEvent("ack-failed:t1"));
    }

    [Fact]
    public async Task GracefulShutdown_FinishesRunningTaskBeforeClosingConsumer()
    {
        var worker = CreateWorker();
        _broker.Enqueue(CreateMessage("t1", BlockingTask.TaskName));

        await worker.StartAsync(CancellationToken.None);
        await _gate.Started.Task.WaitAsync(WaitTimeout);

        // t2 is prefetched while t1 runs, so shutdown must hand it back unprocessed
        _broker.Enqueue(CreateMessage("t2", EchoTask.TaskName));
        await WaitForAsync(() => _broker.HasEvent("deliver:t2"));

        var stopping = worker.StopAsync(CancellationToken.None);
        _gate.Release.SetResult();
        await stopping.WaitAsync(WaitTimeout);

        Assert.True(_broker.HasEvent("ack:t1"));
        Assert.True(_broker.HasEvent("requeue:t2"));
        Assert.True(_broker.IndexOf("ack:t1") < _broker.IndexOf("close"));
        Assert.Empty(_broker.UnsettledWhenClosed);
        Assert.Equal(TaskState.Success, (await _backend.GetResultAsync("t1"))?.State);
        Assert.Null(await _backend.GetResultAsync("t2"));
    }

    [Fact]
    public async Task ForcedShutdown_ReturnsInterruptedTaskOnlyAfterItStops()
    {
        var worker = CreateWorker(o => o.ShutdownTimeout = TimeSpan.FromMilliseconds(100));
        _broker.Enqueue(CreateMessage("t1", BlockingTask.TaskName));

        await worker.StartAsync(CancellationToken.None);
        await _gate.Started.Task.WaitAsync(WaitTimeout);
        await worker.StopAsync(CancellationToken.None).WaitAsync(WaitTimeout);

        Assert.True(_gate.Cancelled);
        Assert.True(_broker.HasEvent("requeue:t1"));
        Assert.True(_broker.IndexOf("requeue:t1") < _broker.IndexOf("close"));
        Assert.Empty(_broker.UnsettledWhenClosed);
        Assert.Null(await _backend.GetResultAsync("t1"));
    }

    [Fact]
    public async Task ShutdownWithoutGracePeriod_ReturnsInterruptedTaskWithoutRecordingFailure()
    {
        var worker = CreateWorker(o => o.EnableGracefulShutdown = false);
        _broker.Enqueue(CreateMessage("t1", BlockingTask.TaskName));

        await worker.StartAsync(CancellationToken.None);
        await _gate.Started.Task.WaitAsync(WaitTimeout);
        await worker.StopAsync(CancellationToken.None).WaitAsync(WaitTimeout);

        Assert.True(_broker.HasEvent("requeue:t1"));
        Assert.False(_broker.HasEvent("ack:t1"));
        Assert.DoesNotContain(_backend.AttemptedStores, r => r.State == TaskState.Failure);
    }

    [Fact]
    public async Task BrokerEndsStreamWhileRunning_FailsTheService()
    {
        var worker = CreateWorker();
        _broker.EndStream();

        await worker.StartAsync(CancellationToken.None);

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            worker.ExecuteTask!.WaitAsync(WaitTimeout)
        );
    }

    [Fact]
    public async Task UnsignedMessage_WithSigningRequired_IsDeadLetteredWithoutRunning()
    {
        using var validator = CreateValidator(
            new MessageSecurityOptions
            {
                EnableMessageSigning = true,
                RejectUnsignedMessages = true,
                SigningKey = SigningKey,
            }
        );
        var worker = CreateWorker(securityValidator: validator);
        _broker.Enqueue(CreateMessage("t1", EchoTask.TaskName));

        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("ack:t1"));
        await worker.StopAsync(CancellationToken.None);

        var deadLetter = Assert.Single(await ReadDeadLettersAsync());
        Assert.Equal("t1", deadLetter.TaskId);
        Assert.Equal(DeadLetterReason.Rejected, deadLetter.Reason);

        // Refused on receipt: the message was neither rejected nor recorded, so the task
        // never started
        Assert.False(_broker.HasEvent("reject:t1"));
        Assert.Null(await _backend.GetResultAsync("t1"));
    }

    [Fact]
    public async Task DisallowedTaskName_IsDeadLetteredWithoutRunning()
    {
        using var validator = CreateValidator(
            new MessageSecurityOptions
            {
                EnforceTaskAllowlist = true,
                AllowedTaskNames = ["other.task"],
            }
        );
        var worker = CreateWorker(securityValidator: validator);
        _broker.Enqueue(CreateMessage("t1", EchoTask.TaskName));

        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("ack:t1"));
        await worker.StopAsync(CancellationToken.None);

        var deadLetter = Assert.Single(await ReadDeadLettersAsync());
        Assert.Equal(DeadLetterReason.Rejected, deadLetter.Reason);
        Assert.Null(await _backend.GetResultAsync("t1"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SignedDeliveryWithoutOriginalBody_IsDeadLetteredWithoutRunning(bool empty)
    {
        using var validator = CreateValidator(
            new MessageSecurityOptions { EnableMessageSigning = true, SigningKey = SigningKey }
        );
        var worker = CreateWorker(securityValidator: validator);
        var message = CreateMessage("missing-body", EchoTask.TaskName);
        _broker.Enqueue(message, empty ? [] : null, validator.Sign(_serializer.Serialize(message)));
        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("ack:missing-body"));
        await worker.StopAsync(CancellationToken.None);
        Assert.Equal(DeadLetterReason.Rejected, Assert.Single(await ReadDeadLettersAsync()).Reason);
        Assert.Null(await _backend.GetResultAsync("missing-body"));
    }

    [Fact]
    public async Task SignedMessage_Runs()
    {
        using var validator = CreateValidator(
            new MessageSecurityOptions
            {
                EnableMessageSigning = true,
                RejectUnsignedMessages = true,
                SigningKey = SigningKey,
            }
        );
        var worker = CreateWorker(securityValidator: validator);

        var message = CreateMessage("t1", EchoTask.TaskName);
        var rawBody = _serializer.Serialize(message);
        _broker.Enqueue(message, rawBody, validator.Sign(rawBody));

        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("ack:t1"));
        await worker.StopAsync(CancellationToken.None);

        Assert.Equal(TaskState.Success, (await _backend.GetResultAsync("t1"))?.State);
        Assert.Empty(await ReadDeadLettersAsync());
    }

    [Fact]
    public async Task MessageWhoseBodyDoesNotMatchItsSignature_IsDeadLettered()
    {
        using var validator = CreateValidator(
            new MessageSecurityOptions { EnableMessageSigning = true, SigningKey = SigningKey }
        );
        var worker = CreateWorker(securityValidator: validator);

        var message = CreateMessage("t1", EchoTask.TaskName);
        var tamperedBody = _serializer.Serialize(CreateMessage("t2", EchoTask.TaskName));
        _broker.Enqueue(message, tamperedBody, validator.Sign(_serializer.Serialize(message)));

        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("ack:t1"));
        await worker.StopAsync(CancellationToken.None);

        var deadLetter = Assert.Single(await ReadDeadLettersAsync());
        Assert.Equal(DeadLetterReason.Rejected, deadLetter.Reason);
        Assert.Null(await _backend.GetResultAsync("t1"));
    }

    [Fact]
    public async Task OpenCircuit_ReturnsTheQueueMessagesToTheBrokerUntilItCloses()
    {
        using var factory = CreateCircuitBreakerFactory(failureThreshold: 1);
        var circuit = factory.GetOrCreate("celery");
        circuit.Trip();

        var worker = CreateWorker(circuitBreakerFactory: factory);
        _broker.Enqueue(CreateMessage("t1", EchoTask.TaskName));

        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("requeue:t1"));

        Assert.False(_broker.HasEvent("ack:t1"));
        Assert.Null(await _backend.GetResultAsync("t1"));

        // Once the circuit closes, the same queue runs its tasks again
        circuit.Reset();
        _broker.Enqueue(CreateMessage("t2", EchoTask.TaskName));

        await WaitForAsync(() => _broker.HasEvent("ack:t2"));
        await worker.StopAsync(CancellationToken.None);

        Assert.Equal(TaskState.Success, (await _backend.GetResultAsync("t2"))?.State);
    }

    [Fact]
    public async Task InfrastructureFailure_OpensTheQueueAndGlobalCircuits()
    {
        using var factory = CreateCircuitBreakerFactory(failureThreshold: 1);
        _backend.FailStateUpdates = true;

        var worker = CreateWorker(circuitBreakerFactory: factory);
        _broker.Enqueue(CreateMessage("t1", EchoTask.TaskName));

        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("requeue:t1"));
        await worker.StopAsync(CancellationToken.None);

        Assert.Equal(CircuitState.Open, factory.GetOrCreate("celery").State);
        Assert.Equal(CircuitState.Open, factory.GlobalCircuitBreaker.State);
    }

    [Fact]
    public async Task SuccessfulTask_RecordsCircuitSuccess()
    {
        using var factory = CreateCircuitBreakerFactory(failureThreshold: 3);
        _backend.FailStateUpdates = true;

        var worker = CreateWorker(circuitBreakerFactory: factory);
        _broker.Enqueue(CreateMessage("t1", EchoTask.TaskName));

        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("requeue:t1"));

        // One failure, below the threshold, so the circuit stays closed for the next message
        Assert.Equal(CircuitState.Closed, factory.GetOrCreate("celery").State);
        Assert.Equal(1, factory.GetOrCreate("celery").FailureCount);

        _backend.FailStateUpdates = false;
        _broker.Enqueue(CreateMessage("t2", EchoTask.TaskName));

        await WaitForAsync(() => _broker.HasEvent("ack:t2"));
        await worker.StopAsync(CancellationToken.None);

        Assert.Equal(0, factory.GetOrCreate("celery").FailureCount);
    }

    [Fact]
    public async Task ProcessingATask_IsCountedAsWorkerActivity()
    {
        var activity = new WorkerActivity();
        var worker = CreateWorker(activity: activity);
        _broker.Enqueue(CreateMessage("t1", EchoTask.TaskName));

        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("ack:t1"));
        await worker.StopAsync(CancellationToken.None);

        Assert.Equal(1, activity.ProcessedTasks);
        Assert.Equal(0, activity.ActiveTasks);
    }

    [Fact]
    public async Task AFutureEta_IsWaitedForInTheWorkerAndThenRun()
    {
        var time = CreateFakeTime();
        var worker = CreateWorker(o => o.MaxEtaWait = TimeSpan.FromMinutes(1), timeProvider: time);
        _broker.Enqueue(
            CreateMessage("t1", EchoTask.TaskName) with
            {
                Eta = time.GetUtcNow().AddSeconds(30),
            }
        );

        await worker.StartAsync(CancellationToken.None);

        // The worker holds the message until its ETA passes, then runs it
        await WaitForTimeAsync(() => _broker.HasEvent("ack:t1"), time);
        await worker.StopAsync(CancellationToken.None);

        Assert.Equal(TaskState.Success, (await _backend.GetResultAsync("t1"))?.State);
        Assert.False(_broker.HasEvent("requeue:t1"));
    }

    [Fact]
    public async Task AnEtaBeyondTheWait_IsReturnedToTheBroker()
    {
        var time = CreateFakeTime();
        var worker = CreateWorker(o => o.MaxEtaWait = TimeSpan.FromSeconds(5), timeProvider: time);
        _broker.Enqueue(
            CreateMessage("t1", EchoTask.TaskName) with
            {
                Eta = time.GetUtcNow().AddMinutes(10),
            }
        );

        await worker.StartAsync(CancellationToken.None);

        await WaitForTimeAsync(() => _broker.HasEvent("requeue:t1"), time);
        await worker.StopAsync(CancellationToken.None);

        Assert.False(_broker.HasEvent("ack:t1"));
        Assert.Null(await _backend.GetResultAsync("t1"));
    }

    [Fact]
    public async Task AnEtaThatExpiresWhileWaiting_IsDeadLettered()
    {
        var time = CreateFakeTime();
        var worker = CreateWorker(o => o.MaxEtaWait = TimeSpan.FromMinutes(1), timeProvider: time);
        _broker.Enqueue(
            CreateMessage("t1", EchoTask.TaskName) with
            {
                Eta = time.GetUtcNow().AddSeconds(30),
                Expires = time.GetUtcNow().AddSeconds(10),
            }
        );

        await worker.StartAsync(CancellationToken.None);

        await WaitForTimeAsync(() => _broker.HasEvent("ack:t1"), time);
        await worker.StopAsync(CancellationToken.None);

        var deadLetter = Assert.Single(await ReadDeadLettersAsync());
        Assert.Equal(DeadLetterReason.Expired, deadLetter.Reason);
        Assert.Null(await _backend.GetResultAsync("t1"));
    }

    private static FakeTimeProvider CreateFakeTime() =>
        new(new DateTimeOffset(2026, 10, 12, 12, 0, 0, TimeSpan.Zero));

    /// <summary>
    /// Waits for a condition while advancing the fake clock, so the worker's ETA wait completes
    /// without real waiting.
    /// </summary>
    private static async Task WaitForTimeAsync(Func<bool> condition, FakeTimeProvider time)
    {
        using var timeout = new CancellationTokenSource(WaitTimeout);
        while (!condition())
        {
            time.Advance(TimeSpan.FromSeconds(5));
            await Task.Delay(10, timeout.Token);
        }
    }

    public async ValueTask DisposeAsync()
    {
        _gate.Release.TrySetResult();
        _worker?.Dispose();
        await _serviceProvider.DisposeAsync();
    }

    [Fact]
    public async Task PrefetchedMessage_ExpiresBeforeExecution()
    {
        var time = CreateFakeTime();
        var worker = CreateWorker(timeProvider: time);
        await _backend.UpdateStateAsync("queued", TaskState.Pending);
        _broker.Enqueue(CreateMessage("hold", BlockingTask.TaskName));
        await worker.StartAsync(CancellationToken.None);
        await _gate.Started.Task.WaitAsync(WaitTimeout);
        _broker.Enqueue(
            CreateMessage("queued", EchoTask.TaskName) with
            {
                Expires = time.GetUtcNow().AddSeconds(30),
            }
        );
        _broker.Enqueue(CreateMessage("barrier", EchoTask.TaskName));
        await WaitForAsync(() => _broker.HasEvent("deliver:barrier"));
        time.Advance(TimeSpan.FromMinutes(1));
        _gate.Release.TrySetResult();
        await WaitForAsync(() => _broker.HasEvent("ack:queued"));
        await worker.StopAsync(CancellationToken.None);
        Assert.Equal(TaskState.Rejected, (await _backend.GetResultAsync("queued"))?.State);
        Assert.Equal(DeadLetterReason.Expired, Assert.Single(await ReadDeadLettersAsync()).Reason);
        await _signals
            .DidNotReceive()
            .DispatchAsync(
                Arg.Is<TaskPreRunSignal>(s => s.TaskId == "queued"),
                Arg.Any<CancellationToken>()
            );
    }

    [Fact]
    public async Task DisabledDelayQueue_RepublishesWithEta()
    {
        await using var store = new DelayedMessageStore(new InMemoryStorageProvider());
        var worker = CreateWorker(delayStore: store);
        _broker.Enqueue(CreateMessage("backoff", BackoffTask.TaskName));
        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("ack:backoff"));
        await worker.StopAsync(CancellationToken.None);
        Assert.Equal(TaskState.Retry, (await _backend.GetResultAsync("backoff"))?.State);
        Assert.Equal(0L, await store.GetPendingCountAsync());
        Assert.NotNull(Assert.Single(_broker.Published).Eta);
    }

    [Fact]
    public async Task UnknownTask_ResolvesPendingResult()
    {
        var worker = CreateWorker();
        await _backend.UpdateStateAsync("unknown", TaskState.Pending);
        _broker.Enqueue(CreateMessage("unknown", "unregistered"));
        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("reject:unknown"));
        await worker.StopAsync(CancellationToken.None);
        Assert.Equal(TaskState.Rejected, await _backend.GetStateAsync("unknown"));
    }

    [Fact]
    public async Task QueuedFailureSignal_AcknowledgesFailedTask()
    {
        await using var queue = new SignalStore(new InMemoryStorageProvider());
        var queued = new QueuedTaskSignalDispatcher(
            queue,
            NullLogger<QueuedTaskSignalDispatcher>.Instance
        );
        var worker = CreateWorker(
            o => o.ExceptionMessageRedactor = _ => "sanitized",
            dispatcher: queued
        );
        _broker.Enqueue(CreateMessage("failed-body", BrokenTask.TaskName));
        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() =>
            _broker.HasEvent("requeue:failed-body") || _broker.HasEvent("ack:failed-body")
        );
        await worker.StopAsync(CancellationToken.None);
        Assert.Equal(TaskState.Failure, await _backend.GetStateAsync("failed-body"));
        Assert.True(_broker.HasEvent("ack:failed-body"));
        var messages = await queue.DequeueAsync().ToListAsync();
        var failure = Assert.Single(messages, m => m.SignalType == "task-failure");
        Assert.DoesNotContain("test failure", failure.Payload);
        Assert.Contains("sanitized", failure.Payload);
    }

    private sealed class BrokenTask : ITask<TestInput>
    {
        public static string TaskName => "test.broken";

        public Task ExecuteAsync(
            TestInput input,
            ITaskContext context,
            CancellationToken cancellationToken = default
        ) => throw new InvalidOperationException("test failure");
    }

    [Fact]
    public async Task QueuedFailureSignal_RoundTripsThrownException()
    {
        await using var queue = new SignalStore(new InMemoryStorageProvider());
        var dispatcher = new QueuedTaskSignalDispatcher(
            queue,
            NullLogger<QueuedTaskSignalDispatcher>.Instance
        );
        try
        {
            throw new InvalidOperationException("test failure");
        }
        catch (InvalidOperationException thrown)
        {
            await dispatcher.DispatchAsync(
                new TaskFailureSignal
                {
                    TaskId = "test",
                    TaskName = "test",
                    Duration = TimeSpan.Zero,
                    Timestamp = DateTimeOffset.UtcNow,
                    Exception = thrown,
                }
            );
        }
        var stored = Assert.Single(await queue.DequeueAsync().ToListAsync());
        var recovered = Assert.IsType<TaskFailureSignal>(
            stored.Deserialize(
                new System.Text.Json.JsonSerializerOptions { PropertyNameCaseInsensitive = true }
            )
        );
        Assert.Equal("test failure", recovered.Exception.Message);
        Assert.Null(recovered.Exception.StackTrace);
        Assert.DoesNotContain("targetSite", stored.Payload);
    }

    [Fact]
    public async Task CancelledCallbackPublish_ReturnsDeliveryAndKeepsWorkerRunning()
    {
        var worker = CreateWorker();
        _broker.CancelPublish = true;
        _broker.Enqueue(
            CreateMessage("linked", EchoTask.TaskName) with
            {
                Link = new Signature { TaskName = EchoTask.TaskName },
            }
        );
        _broker.Enqueue(CreateMessage("later", EchoTask.TaskName));
        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("cancelled-publish"));
        await WaitForAsync(() => _broker.HasEvent("ack:later"));
        await worker.StopAsync(CancellationToken.None);
        Assert.True(_broker.HasEvent("requeue:linked"));
    }

    [Fact]
    public async Task UnknownTask_PreservesExistingTerminalState()
    {
        await _backend.UpdateStateAsync("completed", TaskState.Success);
        var worker = CreateWorker();
        _broker.Enqueue(CreateMessage("completed", "unregistered"));
        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("reject:completed"));
        await worker.StopAsync(CancellationToken.None);
        Assert.Equal(TaskState.Success, await _backend.GetStateAsync("completed"));
        await _signals
            .DidNotReceive()
            .DispatchAsync(Arg.Any<TaskRejectedSignal>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task EnabledDelayQueue_StoresOrdinaryBackoffEvenWhenRateLimitRoutingIsOff()
    {
        await using var store = new DelayedMessageStore(new InMemoryStorageProvider());
        var worker = CreateWorker(
            o =>
            {
                o.UseDelayQueue = true;
                o.RequeueRateLimitedToDelayQueue = false;
            },
            delayStore: store
        );
        _broker.Enqueue(CreateMessage("backoff", BackoffTask.TaskName));
        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("ack:backoff"));
        await worker.StopAsync(CancellationToken.None);
        Assert.Equal(1L, await store.GetPendingCountAsync());
        Assert.Empty(_broker.Published);
    }

    [Theory]
    [InlineData("test.retrying", "recover")]
    [InlineData("test.broken", "recover:link-error")]
    [InlineData("test.echo", "recover:link")]
    public async Task Redelivery_AfterPublishFailure_ResumesWithoutRunningBodyAgain(
        string task,
        string expectedId
    )
    {
        var worker = CreateWorker();
        var message = CreateMessage("recover", task) with
        {
            Link = new Signature { TaskName = EchoTask.TaskName },
            LinkError = new Signature { TaskName = EchoTask.TaskName },
        };
        _broker.FailPublish = true;
        _broker.Enqueue(message);
        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("requeue:recover"));
        var original = await _backend.GetResultAsync(message.Id);
        Assert.NotNull(original?.PendingDelivery);
        _broker.FailPublish = false;
        _broker.Enqueue(message);
        await WaitForAsync(() => _broker.HasEvent("ack:recover"));
        await worker.StopAsync(CancellationToken.None);
        Assert.Equal(expectedId, Assert.Single(_broker.Published).Id);
        await _signals
            .Received(1)
            .DispatchAsync(Arg.Any<TaskPreRunSignal>(), Arg.Any<CancellationToken>());
        var recovered = await _backend.GetResultAsync(message.Id);
        Assert.Equal(original.CompletedAt, recovered!.CompletedAt);
        if (original.State == TaskState.Retry)
        {
            await _signals
                .Received(1)
                .DispatchAsync(Arg.Any<TaskRetrySignal>(), Arg.Any<CancellationToken>());
        }
        else
        {
            Assert.Null(recovered.PendingDelivery);
            Assert.True(recovered.FollowUpsPublished);
        }
    }

    [Fact]
    public async Task Redelivery_AfterRetryNotificationOutage_NotifiesBeforeRepublishing()
    {
        var worker = CreateWorker();
        var message = CreateMessage("notify", RetryingTask.TaskName);
        var calls = 0;
#pragma warning disable CA2012 // NSubstitute consumes the configured ValueTask.
        _signals
            .DispatchAsync(Arg.Any<TaskRetrySignal>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
                ++calls == 1
                    ? ValueTask.FromException(new IOException("queue offline"))
                    : ValueTask.CompletedTask
            );
#pragma warning restore CA2012
        _broker.Enqueue(message);
        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("requeue:notify"));
        Assert.Empty(_broker.Published);
        Assert.False((await _backend.GetResultAsync(message.Id))!.SignalsPublished);
        _broker.Enqueue(message);
        await WaitForAsync(() => _broker.HasEvent("ack:notify"));
        await worker.StopAsync(CancellationToken.None);
        Assert.Equal(2, calls);
        Assert.Equal(1, Assert.Single(_broker.Published).Retries);
        Assert.True((await _backend.GetResultAsync(message.Id))!.SignalsPublished);
        await _signals
            .Received(1)
            .DispatchAsync(Arg.Any<TaskPreRunSignal>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Redelivery_AfterFailureNotificationOutage_RetriesOnlyNotification()
    {
        var worker = CreateWorker();
        var message = CreateMessage("failed", BrokenTask.TaskName);
        var calls = 0;
#pragma warning disable CA2012 // NSubstitute consumes the configured ValueTask.
        _signals
            .DispatchAsync(Arg.Any<TaskFailureSignal>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
                ++calls == 1
                    ? ValueTask.FromException(new IOException("queue offline"))
                    : ValueTask.CompletedTask
            );
#pragma warning restore CA2012
        _broker.Enqueue(message);
        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("requeue:failed"));
        Assert.False((await _backend.GetResultAsync(message.Id))!.SignalsPublished);
        _broker.Enqueue(message);
        await WaitForAsync(() => _broker.HasEvent("ack:failed"));
        await worker.StopAsync(CancellationToken.None);
        Assert.Equal(2, calls);
        Assert.True((await _backend.GetResultAsync(message.Id))!.SignalsPublished);
        await _signals
            .Received(1)
            .DispatchAsync(Arg.Any<TaskPreRunSignal>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Redelivery_AfterLinkFailure_DoesNotRepublishCheckpointedChain()
    {
        var worker = CreateWorker(inboxDeduplication: true);
        var step = new Signature { TaskName = EchoTask.TaskName };
        var message = CreateMessage("both", EchoTask.TaskName) with
        {
            Chain = [new ChainStep { TaskId = "chain-step", Signature = step }],
            Link = step,
        };
        _broker.FailPublishFor = "both:link";
        _broker.Enqueue(message);
        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("requeue:both"));
        var pending = await _inbox.GetOutcomeAsync(message.Id);
        Assert.True(pending!.ChainPublished);
        Assert.False(pending.FollowUpsPublished);
        _broker.FailPublishFor = null;
        _broker.Enqueue(message);
        await WaitForAsync(() => _broker.HasEvent("ack:both"));
        await worker.StopAsync(CancellationToken.None);
        Assert.Equal(["chain-step", "both:link"], _broker.Published.Select(m => m.Id));
        Assert.True((await _inbox.GetOutcomeAsync(message.Id))!.FollowUpsPublished);
    }

    [Fact]
    public async Task SuppressedOutput_IsOmittedFromInboxAndSignals()
    {
        var worker = CreateWorker(inboxDeduplication: true);
        _broker.Enqueue(CreateMessage("private", EchoTask.TaskName) with { StoreResult = false });
        await worker.StartAsync(CancellationToken.None);
        await WaitForAsync(() => _broker.HasEvent("ack:private"));
        await worker.StopAsync(CancellationToken.None);
        var outcome = await _inbox.GetOutcomeAsync("private");
        Assert.NotNull(outcome);
        Assert.Null(outcome.Result);
        Assert.True(outcome.SignalsPublished);
        await _signals
            .Received(1)
            .DispatchAsync(
                Arg.Is<TaskSuccessSignal>(s => s.Result == null),
                Arg.Any<CancellationToken>()
            );
        await _signals
            .Received(1)
            .DispatchAsync(
                Arg.Is<TaskPostRunSignal>(s => s.Result == null),
                Arg.Any<CancellationToken>()
            );
    }

    private sealed class BackoffTask : ITask<TestInput>
    {
        public static string TaskName => "test.backoff";

        public Task ExecuteAsync(
            TestInput input,
            ITaskContext context,
            CancellationToken cancellationToken = default
        ) =>
            throw new RetryException(
                countdown: TimeSpan.FromSeconds(15),
                new InvalidOperationException("Transient")
            );
    }

    private CeleryWorkerService CreateWorker(
        Action<WorkerOptions>? configure = null,
        IMessageSecurityValidator? securityValidator = null,
        ICircuitBreakerFactory? circuitBreakerFactory = null,
        WorkerActivity? activity = null,
        TimeProvider? timeProvider = null,
        IDeadLetterHandler? deadLetterHandler = null,
        bool inboxDeduplication = false,
        IMessageSerializer? serializer = null,
        IDelayedMessageStore? delayStore = null,
        ITaskSignalDispatcher? dispatcher = null
    )
    {
        var options = new WorkerOptions
        {
            Concurrency = 1,
            PrefetchCount = 1,
            EnableRevocation = false,
            EnableRateLimiting = false,
            InfrastructureFailureRequeueDelay = TimeSpan.Zero,
            ShutdownTimeout = WaitTimeout,
        };
        configure?.Invoke(options);
        var workerOptions = Options.Create(options);

        var registry = new TaskRegistry();
        registry.Register(typeof(EchoTask), EchoTask.TaskName);
        registry.Register(typeof(BlockingTask), BlockingTask.TaskName);
        registry.Register(typeof(RetryingTask), RetryingTask.TaskName);
        registry.Register(typeof(BrokenTask), BrokenTask.TaskName);
        registry.Register(typeof(BackoffTask), BackoffTask.TaskName);
        registry.Register(typeof(RejectingTask), RejectingTask.TaskName);

        var filterOptions = new TaskFilterOptions();
        if (inboxDeduplication)
            filterOptions.GlobalFilterTypes.Add(typeof(InboxDeduplicationFilter));

        var executor = new TaskExecutor(
            registry,
            _serviceProvider,
            serializer ?? new JsonMessageSerializer(),
            _backend,
            new RevocationManager(workerOptions, NullLogger<RevocationManager>.Instance),
            new TaskFilterPipeline(
                _serviceProvider,
                Options.Create(filterOptions),
                NullLogger<TaskFilterPipeline>.Instance
            ),
            workerOptions,
            NullLogger<TaskExecutor>.Instance,
            inboxStore: inboxDeduplication ? _inbox : null,
            timeProvider: timeProvider,
            signalDispatcher: dispatcher ?? _signals
        );

        _worker = new CeleryWorkerService(
            _broker,
            executor,
            workerOptions,
            NullLogger<CeleryWorkerService>.Instance,
            delayedMessageStore: delayStore,
            shutdownHandler: new GracefulShutdownHandler(
                NullLogger<GracefulShutdownHandler>.Instance
            ),
            deadLetterHandler: deadLetterHandler ?? CreateDeadLetterHandler(),
            securityValidator: securityValidator,
            circuitBreakerFactory: circuitBreakerFactory,
            activity: activity,
            timeProvider: timeProvider
        );
        return _worker;
    }

    private static TaskMessage CreateMessage(string taskId, string taskName) =>
        new()
        {
            Id = taskId,
            Task = taskName,
            Args = new JsonMessageSerializer().Serialize(new TestInput { Value = 1 }),
            ContentType = "application/json",
            Timestamp = DateTimeOffset.UtcNow,
            Queue = "celery",
        };

    private static async Task WaitForAsync(Func<bool> condition)
    {
        using var timeout = new CancellationTokenSource(WaitTimeout);
        while (!condition())
        {
            await Task.Delay(10, timeout.Token);
        }
    }

    /// <summary>
    /// Broker that records settlements and, like RabbitMQ, returns every unsettled message
    /// when the consumer closes.
    /// </summary>
    private sealed class RecordingBroker : IMessageBroker
    {
        private readonly Channel<BrokerMessage> _pending = Channel.CreateUnbounded<BrokerMessage>();
        private readonly ConcurrentDictionary<string, BrokerMessage> _unsettled = new();
        private readonly ConcurrentQueue<string> _events = new();

        public ConcurrentQueue<TaskMessage> Published { get; } = new();
        public bool FailPublish { get; set; }
        public string? FailPublishFor { get; set; }
        public bool CancelPublish { get; set; }

        public string? FailAckFor { get; set; }

        public IReadOnlyCollection<string> UnsettledWhenClosed { get; private set; } = [];

        public void Enqueue(
            TaskMessage message,
            byte[]? rawBody = null,
            string? signature = null
        ) =>
            _pending.Writer.TryWrite(
                new BrokerMessage
                {
                    Message = message,
                    DeliveryTag = Guid.NewGuid(),
                    Queue = message.Queue,
                    ReceivedAt = DateTimeOffset.UtcNow,
                    RawBody = rawBody,
                    Signature = signature,
                }
            );

        public void EndStream() => _pending.Writer.Complete();

        public bool HasEvent(string name) => _events.Contains(name);

        public int IndexOf(string name) => _events.ToList().IndexOf(name);

        public ValueTask PublishAsync(
            TaskMessage message,
            CancellationToken cancellationToken = default
        )
        {
            if (CancelPublish)
            {
                _events.Enqueue("cancelled-publish");
                return ValueTask.FromException(new TaskCanceledException("Broker timeout"));
            }
            if (FailPublish || FailPublishFor == message.Id)
            {
                return ValueTask.FromException(new InvalidOperationException("Broker unavailable"));
            }

            Published.Enqueue(message);
            _events.Enqueue($"publish:{message.Id}");
            return ValueTask.CompletedTask;
        }

        public async IAsyncEnumerable<BrokerMessage> ConsumeAsync(
            IReadOnlyList<string> queues,
            [EnumeratorCancellation] CancellationToken cancellationToken = default
        )
        {
            try
            {
                while (await _pending.Reader.WaitToReadAsync(cancellationToken))
                {
                    while (_pending.Reader.TryRead(out var message))
                    {
                        _unsettled[message.Message.Id] = message;
                        _events.Enqueue($"deliver:{message.Message.Id}");
                        yield return message;
                    }
                }
            }
            finally
            {
                UnsettledWhenClosed = _unsettled.Keys.ToList();
                _events.Enqueue("close");
            }
        }

        public ValueTask AckAsync(
            BrokerMessage message,
            CancellationToken cancellationToken = default
        )
        {
            if (FailAckFor == message.Message.Id)
            {
                _events.Enqueue($"ack-failed:{message.Message.Id}");
                return ValueTask.FromException(new InvalidOperationException("Ack failed"));
            }

            return Settle(message, "ack");
        }

        public ValueTask RejectAsync(
            BrokerMessage message,
            bool requeue = false,
            CancellationToken cancellationToken = default
        ) => Settle(message, requeue ? "requeue" : "reject");

        public ValueTask<bool> IsHealthyAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(true);

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private ValueTask Settle(BrokerMessage message, string action)
        {
            _unsettled.TryRemove(message.Message.Id, out _);
            _events.Enqueue($"{action}:{message.Message.Id}");
            return ValueTask.CompletedTask;
        }
    }

    /// <summary>
    /// In-memory result backend whose writes can be made to fail.
    /// </summary>
    private sealed class FaultyResultBackend : IResultBackend
    {
        private readonly ResultBackend _inner = new(new InMemoryStorageProvider());

        public bool FailStateUpdates { get; set; }

        public bool FailResultStores { get; set; }

        public bool FailFollowUpCheckpoints { get; set; }

        public ConcurrentQueue<TaskResult> AttemptedStores { get; } = new();

        public ValueTask StoreResultAsync(
            TaskResult result,
            TimeSpan? expiry = null,
            CancellationToken cancellationToken = default
        )
        {
            AttemptedStores.Enqueue(result);

            return (FailResultStores || (FailFollowUpCheckpoints && result.FollowUpsPublished))
                ? ValueTask.FromException(new InvalidOperationException("Backend unavailable"))
                : _inner.StoreResultAsync(result, expiry, cancellationToken);
        }

        public ValueTask<TaskResult?> GetResultAsync(
            string taskId,
            CancellationToken cancellationToken = default
        ) => _inner.GetResultAsync(taskId, cancellationToken);

        public Task<TaskResult> WaitForResultAsync(
            string taskId,
            TimeSpan? timeout = null,
            CancellationToken cancellationToken = default
        ) => _inner.WaitForResultAsync(taskId, timeout, cancellationToken);

        public ValueTask UpdateStateAsync(
            string taskId,
            TaskState state,
            object? metadata = null,
            CancellationToken cancellationToken = default
        ) =>
            FailStateUpdates
                ? ValueTask.FromException(new InvalidOperationException("Backend unavailable"))
                : _inner.UpdateStateAsync(taskId, state, metadata, cancellationToken);

        public ValueTask<TaskState?> GetStateAsync(
            string taskId,
            CancellationToken cancellationToken = default
        ) => _inner.GetStateAsync(taskId, cancellationToken);

        public ValueTask DisposeAsync() => _inner.DisposeAsync();
    }

    private sealed class TaskGate
    {
        public TaskCompletionSource Started { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool Cancelled { get; set; }
    }

    private sealed class EchoTask : ITask<TestInput, TestInput>
    {
        public static string TaskName => "test.echo";

        public Task<TestInput> ExecuteAsync(
            TestInput input,
            ITaskContext context,
            CancellationToken cancellationToken = default
        ) => Task.FromResult(input);
    }

    private sealed class BlockingTask(TaskGate gate) : ITask<TestInput>
    {
        public static string TaskName => "test.blocking";

        public async Task ExecuteAsync(
            TestInput input,
            ITaskContext context,
            CancellationToken cancellationToken = default
        )
        {
            gate.Started.TrySetResult();

            try
            {
                await gate.Release.Task.WaitAsync(cancellationToken);
            }
            catch (OperationCanceledException)
            {
                gate.Cancelled = true;
                throw;
            }
        }
    }

    private sealed class RetryingTask : ITask<TestInput>
    {
        public static string TaskName => "test.retrying";

        public Task ExecuteAsync(
            TestInput input,
            ITaskContext context,
            CancellationToken cancellationToken = default
        ) => throw new RetryException(countdown: null, new InvalidOperationException("Transient"));
    }

    private static byte[] SigningKey => "0123456789abcdef0123456789abcdef"u8.ToArray();

    private static MessageSecurityValidator CreateValidator(MessageSecurityOptions options) =>
        new(Options.Create(options), NullLogger<MessageSecurityValidator>.Instance);

    private static CircuitBreakerFactory CreateCircuitBreakerFactory(int failureThreshold) =>
        new(
            Options.Create(
                new CircuitBreakerOptions
                {
                    FailureThreshold = failureThreshold,
                    OpenDuration = TimeSpan.FromMinutes(5),
                }
            ),
            NullLoggerFactory.Instance
        );

    private DeadLetterHandler CreateDeadLetterHandler() =>
        new(
            _serializer,
            Options.Create(new DeadLetterOptions()),
            NullLogger<DeadLetterHandler>.Instance,
            _deadLetters
        );

    private async Task<List<DeadLetterMessage>> ReadDeadLettersAsync()
    {
        var messages = new List<DeadLetterMessage>();
        await foreach (var message in _deadLetters.GetAllAsync())
        {
            messages.Add(message);
        }

        return messages;
    }

    private sealed class RejectingTask : ITask<TestInput>
    {
        public static string TaskName => "test.rejecting";

        public Task ExecuteAsync(
            TestInput input,
            ITaskContext context,
            CancellationToken cancellationToken = default
        ) => throw new RejectException("Not wanted");
    }

    private sealed class TestInput
    {
        public int Value { get; set; }
    }
}
