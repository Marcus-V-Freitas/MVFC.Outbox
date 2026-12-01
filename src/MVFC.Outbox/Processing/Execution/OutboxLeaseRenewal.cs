using MVFC.Outbox.Configuration;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace MVFC.Outbox.Processing.Execution;

/// <summary>Renews one acquisition and recovers its lease after transient persistence failures.</summary>
internal sealed class OutboxLeaseRenewal(
    IServiceScopeFactory scopes, OutboxOptions options, TimeProvider clock, RetryDelay retryDelay, ILogger logger)
{
    private DateTime OwnerNow => clock.GetUtcNow().UtcDateTime + options.ClockSkewTolerance;

    internal async ValueTask<bool> RenewAsync(OutboxMessage message, CancellationToken token)
    {
        for (var attempt = 1; attempt <= options.ConfirmationRetryAttempts; attempt++)
        {
            token.ThrowIfCancellationRequested();

            var now = OwnerNow;

            if (message.LeaseUntilUtc.GetValueOrDefault() <= now + options.ConfirmationTimeout)
                return false;

            try
            {
                using CancellationTokenSource timeout = new(options.ConfirmationTimeout, clock);
                using var linked = CancellationTokenSource.CreateLinkedTokenSource(token, timeout.Token);
                var renewed = await RenewOnceAsync(message, now, linked.Token).ConfigureAwait(false);

                if (!renewed)
                    return false;

                message.LeaseUntilUtc = now + options.LeaseDuration;

                return true;
            }
            catch (Exception exception) when (!token.IsCancellationRequested)
            {
                OutboxLog.ConfirmationFailed(logger, message.Id, exception);

                if (!await ReadLeaseAsync(message, token).ConfigureAwait(false) ||
                    message.LeaseUntilUtc.GetValueOrDefault() <= OwnerNow + options.ConfirmationTimeout + options.InitialRetryDelay)
                    return false;

                if (attempt < options.ConfirmationRetryAttempts)
                    await Task.Delay(retryDelay.ForAttempt(attempt), clock, token).ConfigureAwait(false);
            }
        }

        return false;
    }

    private async ValueTask<bool> RenewOnceAsync(OutboxMessage message, DateTime now, CancellationToken token)
    {
        var scope = scopes.CreateAsyncScope();
        await using var disposal = scope.ConfigureAwait(false);
        var store = (IOutboxExecutionStore)scope.ServiceProvider.GetRequiredService<IOutboxStore>();

        return await store.RenewAsync(message.Id, message.LeaseToken!.Value, now, options.LeaseDuration, token).ConfigureAwait(false);
    }

    private async ValueTask<bool> ReadLeaseAsync(OutboxMessage message, CancellationToken token)
    {
        try
        {
            using CancellationTokenSource timeout = new(options.ConfirmationTimeout, clock);
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(token, timeout.Token);
            var state = await ReadExecutionAsync(message.Id, linked.Token).ConfigureAwait(false);

            if (state is null || state.LeaseToken != message.LeaseToken!.Value || state.LeaseUntilUtc.GetValueOrDefault() <= OwnerNow + options.ConfirmationTimeout)
                return false;

            message.LeaseUntilUtc = state.LeaseUntilUtc;

            return true;
        }
        catch (Exception exception) when (!token.IsCancellationRequested)
        {
            OutboxLog.ConfirmationFailed(logger, message.Id, exception);

            return message.LeaseUntilUtc.GetValueOrDefault() > OwnerNow + options.ConfirmationTimeout;
        }
    }

    private async ValueTask<OutboxMessage?> ReadExecutionAsync(Guid id, CancellationToken token)
    {
        var scope = scopes.CreateAsyncScope();
        await using var disposal = scope.ConfigureAwait(false);
        var store = (IOutboxExecutionStore)scope.ServiceProvider.GetRequiredService<IOutboxStore>();

        return await store.ReadExecutionAsync(id, token).ConfigureAwait(false);
    }
}
