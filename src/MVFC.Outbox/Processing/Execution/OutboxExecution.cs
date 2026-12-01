using MVFC.Outbox.Configuration;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Messages;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace MVFC.Outbox.Processing.Execution;

/// <summary>Owns one bounded pipeline slot until execution and persistence finish. Renewal and confirmation are serialized per acquisition, never across messages.</summary>
internal sealed class OutboxExecution(
    IServiceScopeFactory scopes, OutboxOptions options, TimeProvider clock, RetryDelay retryDelay,
    ILogger logger, OutboxMessageProcessor processor)
{
    private readonly OutboxLeaseRenewal _leases = new(scopes, options, clock, retryDelay, logger);
    private readonly OutboxConfirmation _confirmation = new(scopes, options, clock, retryDelay, logger);

    internal async Task<OutboxDispatchResult> RunAsync(OutboxMessage message, CancellationToken stopping)
    {
        using CancellationTokenSource drain = new();
        ITimer? deadline = null;

        using var registration = stopping.Register(() => deadline = clock.CreateTimer(_ => drain.Cancel(), null, options.ShutdownDrainTimeout, Timeout.InfiniteTimeSpan));
        using var execution = CancellationTokenSource.CreateLinkedTokenSource(stopping);

        var processing = processor.ProcessAsync(message, execution.Token, options.EnableLeaseRenewal);

        try
        {
            var owned = await RenewLeaseWhileProcessingAsync(processing, message, drain, execution).ConfigureAwait(false);
            var result = await processing.ConfigureAwait(false);

            if (!owned || drain.IsCancellationRequested || (stopping.IsCancellationRequested && result.Uncertain))
                return new(1, 0, 0, 1);

            return await _confirmation.ConfirmAsync(result, drain.Token).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            OutboxLog.ConfirmationFailed(logger, message.Id, exception);

            return new(1, 0, 0, 1);
        }
        finally
        {
            await registration.DisposeAsync().ConfigureAwait(false);

            if (deadline is not null)
                await deadline.DisposeAsync().ConfigureAwait(false);

            await execution.CancelAsync().ConfigureAwait(false);

            try
            {
                await processing.ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                OutboxLog.PublicationFailed(logger, message.Id, message.TopicId, exception);
            }
        }
    }

    private async Task<bool> RenewLeaseWhileProcessingAsync(
        Task<OutboxProcessingResult> processing,
        OutboxMessage message,
        CancellationTokenSource drain,
        CancellationTokenSource execution)
    {
        while (!processing.IsCompleted && options.EnableLeaseRenewal)
        {
            using var wait = CancellationTokenSource.CreateLinkedTokenSource(drain.Token);
            var delay = Task.Delay(options.LeaseRenewalInterval ?? options.LeaseDuration / 3, clock, wait.Token);

            if (await Task.WhenAny(processing, delay).ConfigureAwait(false) == processing)
            {
                await wait.CancelAsync().ConfigureAwait(false);

                break;
            }

            await delay.ConfigureAwait(false);

            if (!await _leases.RenewAsync(message, drain.Token).ConfigureAwait(false))
            {
                await execution.CancelAsync().ConfigureAwait(false);

                return false;
            }
        }

        return true;
    }
}
