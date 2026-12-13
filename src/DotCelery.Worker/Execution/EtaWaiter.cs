using DotCelery.Core.Abstractions;
using Microsoft.Extensions.Logging;

namespace DotCelery.Worker.Execution;

/// <summary>
/// Waits for a message's ETA in the worker, in one task slot, instead of holding the intake
/// loop.
/// </summary>
/// <remarks>
/// The wait is capped at <see cref="WorkerOptions.MaxEtaWait"/>; a message whose ETA is further
/// out goes back to the broker to be redelivered, and one that expires while waiting is
/// dead-lettered.
/// </remarks>
internal sealed class EtaWaiter(
    WorkerOptions options,
    TimeProvider timeProvider,
    ILogger logger,
    WorkerMessageSettler settler
)
{
    /// <summary>
    /// Waits until the message's ETA, if it is still ahead.
    /// </summary>
    /// <returns><c>true</c> when the message should be processed now.</returns>
    public async Task<bool> WaitAsync(BrokerMessage message, CancellationToken executionToken)
    {
        var now = timeProvider.GetUtcNow();
        if (message.Message.Expires < now || message.Message.Eta is not { } eta || eta <= now)
        {
            return true;
        }

        var wait = eta - now;
        if (wait > options.MaxEtaWait)
        {
            wait = options.MaxEtaWait;
        }

        await settler.DelayAsync(wait, executionToken).ConfigureAwait(false);
        if (message.ClaimLost.IsCancellationRequested)
            return false;

        now = timeProvider.GetUtcNow();
        if (eta > now && !(message.Message.Expires < now))
        {
            logger.LogDebug(
                "Task {TaskId} has future ETA {Eta}, returning it to the broker to be redelivered",
                message.Message.Id,
                eta
            );
            await settler.ReturnToBrokerAsync(message).ConfigureAwait(false);
            return false;
        }

        // The executor checks expiry again after prefetch and just before invocation.
        return true;
    }
}
