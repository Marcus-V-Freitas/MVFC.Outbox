using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;

namespace MVFC.Outbox.Processing.Execution;

/// <summary>Renews one acquisition and recovers its lease after transient persistence failures.</summary>
internal sealed class OutboxLeaseRenewal(ProcessingContext context)
{
    private readonly ProcessingContext _context = context;

    private DateTime LeaseNow => _context.Clock.GetUtcNow().UtcDateTime + _context.Options.ClockSkewTolerance;

    internal async ValueTask<bool> RenewAsync(OutboxMessage message, CancellationToken token)
    {
        for (var attempt = 1; attempt <= _context.Options.ConfirmationRetryAttempts; attempt++)
        {
            token.ThrowIfCancellationRequested();

            var now = LeaseNow;

            if (message.LeaseUntilUtc.GetValueOrDefault() <= now + _context.Options.ConfirmationTimeout)
                return false;

            try
            {
                using var timeout = new CancellationTokenSource(_context.Options.ConfirmationTimeout, _context.Clock);

                using var linked = CancellationTokenSource.CreateLinkedTokenSource(token, timeout.Token);

                var renewed = await RenewOnceAsync(message, now, linked.Token).ConfigureAwait(false);

                if (!renewed)
                    return false;

                message.LeaseUntilUtc = now + _context.Options.LeaseDuration;

                return true;
            }
            catch (Exception exception) when (!token.IsCancellationRequested)
            {
                _context.Logger.ConfirmationFailed(message.Id, exception);

                if (!await RecoverForRetryAsync(message, attempt, token).ConfigureAwait(false))
                    return false;
            }
        }

        return false;
    }

    private async ValueTask<bool> RecoverForRetryAsync(OutboxMessage message, int attempt, CancellationToken token)
    {
        if (!await RecoverLeaseAsync(message, token).ConfigureAwait(false))
        {
            return false;
        }

        var delay = _context.RetryDelay.ForRecovery(attempt);

        if (message.LeaseUntilUtc.GetValueOrDefault() <= LeaseNow + _context.Options.ConfirmationTimeout + delay)
        {
            return false;
        }

        if (attempt < _context.Options.ConfirmationRetryAttempts)
            await Task.Delay(delay, _context.Clock, token).ConfigureAwait(false);

        return true;
    }

    private async ValueTask<bool> RenewOnceAsync(OutboxMessage message, DateTime now, CancellationToken token)
    {
        var scope = _context.Scopes.CreateAsyncScope();

        await using var disposal = scope.ConfigureAwait(false);

        var persistence = (IOutboxExecutionPersistence)scope.ServiceProvider.GetRequiredService<IOutboxPersistence>();

        return await persistence.RenewAsync(message.Id, message.LeaseToken!.Value, now, _context.Options.LeaseDuration, token).ConfigureAwait(false);
    }

    private async ValueTask<bool> RecoverLeaseAsync(OutboxMessage message, CancellationToken token)
    {
        try
        {
            using var timeout = new CancellationTokenSource(_context.Options.ConfirmationTimeout, _context.Clock);

            using var linked = CancellationTokenSource.CreateLinkedTokenSource(token, timeout.Token);

            var state = await ReadExecutionAsync(message.Id, linked.Token).ConfigureAwait(false);

            if (state is null || state.LeaseToken != message.LeaseToken!.Value || state.LeaseUntilUtc.GetValueOrDefault() <= LeaseNow + _context.Options.ConfirmationTimeout)
                return false;

            message.LeaseUntilUtc = state.LeaseUntilUtc;

            return true;
        }
        catch (Exception exception) when (!token.IsCancellationRequested)
        {
            _context.Logger.ConfirmationFailed(message.Id, exception);

            return message.LeaseUntilUtc.GetValueOrDefault() > LeaseNow + _context.Options.ConfirmationTimeout;
        }
    }

    private async ValueTask<OutboxMessage?> ReadExecutionAsync(Guid id, CancellationToken token)
    {
        var scope = _context.Scopes.CreateAsyncScope();

        await using var disposal = scope.ConfigureAwait(false);

        var persistence = (IOutboxExecutionPersistence)scope.ServiceProvider.GetRequiredService<IOutboxPersistence>();

        return await persistence.ReadExecutionAsync(id, token).ConfigureAwait(false);
    }
}
