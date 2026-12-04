using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Messages;

namespace MVFC.Outbox.Processing.Execution;

/// <summary>Owns one bounded pipeline slot until execution and persistence finish. Renewal and confirmation are serialized per acquisition, never across messages.</summary>
internal sealed class OutboxExecution(ProcessingContext context, OutboxMessageProcessor processor)
{
    private readonly ProcessingContext _context = context;

    private readonly OutboxMessageProcessor _processor = processor;

    private readonly OutboxLeaseRenewal _leases = new OutboxLeaseRenewal(context);

    private readonly OutboxConfirmation _confirmation = new OutboxConfirmation(context);

    internal async Task<OutboxDispatchResult> RunAsync(OutboxMessage message, CancellationToken stopping)
    {
        using var drain = new CancellationTokenSource();

        ITimer? deadline = null;

        using var registration = stopping.Register(() => deadline = _context.Clock.CreateTimer(
            _ => drain.Cancel(), null, _context.Options.ShutdownDrainTimeout, Timeout.InfiniteTimeSpan));

        using var execution = CancellationTokenSource.CreateLinkedTokenSource(stopping);

        var processing = _processor.ProcessAsync(message, execution.Token, _context.Options.EnableLeaseRenewal);

        try
        {
            var owned = await MaintainLeaseAsync(processing, message, drain, execution).ConfigureAwait(false);

            var result = await processing.ConfigureAwait(false);

            if (!owned || drain.IsCancellationRequested || (stopping.IsCancellationRequested && result.Uncertain))
                return new OutboxDispatchResult(1, 0, 0, 1);

            return await _confirmation.ConfirmAsync(result, drain.Token).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            _context.Logger.ConfirmationFailed(message.Id, exception);

            return new OutboxDispatchResult(1, 0, 0, 1);
        }
        finally
        {
            await registration.DisposeAsync().ConfigureAwait(false);

            if (deadline is not null)
                await deadline.DisposeAsync().ConfigureAwait(false);

            await execution.CancelAsync().ConfigureAwait(false);

            await ObserveProcessingAsync(processing, message).ConfigureAwait(false);
        }
    }

    private async Task ObserveProcessingAsync(Task<OutboxProcessingResult> processing, OutboxMessage message)
    {
        try
        {
            await processing.ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            _context.Logger.PublicationFailed(message.Id, message.EventType, exception);
        }
    }

    private async Task<bool> MaintainLeaseAsync(
        Task<OutboxProcessingResult> processing,
        OutboxMessage message,
        CancellationTokenSource drain,
        CancellationTokenSource execution)
    {
        while (!processing.IsCompleted && _context.Options.EnableLeaseRenewal)
        {
            using var wait = CancellationTokenSource.CreateLinkedTokenSource(drain.Token);

            var delay = Task.Delay(_context.Options.LeaseRenewalInterval ?? _context.Options.LeaseDuration / 3, _context.Clock, wait.Token);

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
