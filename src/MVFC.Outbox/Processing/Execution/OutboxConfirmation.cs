using System.Diagnostics;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace MVFC.Outbox.Processing.Execution;

/// <summary>Persists a definitive execution result without running the message again.</summary>
internal sealed class OutboxConfirmation(
    IServiceScopeFactory scopes, OutboxOptions options, TimeProvider clock, RetryDelay retryDelay, ILogger logger)
{
    private DateTime OwnerNow => clock.GetUtcNow().UtcDateTime + options.ClockSkewTolerance;

    internal async ValueTask<OutboxDispatchResult> ConfirmAsync(OutboxProcessingResult result, CancellationToken token)
    {
        using var activity = OutboxTelemetry.ActivitySource.StartActivity("outbox.confirm");
        var confirmation = CreateConfirmation(result);

        for (var attempt = 1; attempt <= options.ConfirmationRetryAttempts; attempt++)
        {
            token.ThrowIfCancellationRequested();

            try
            {
                using CancellationTokenSource timeout = new(options.ConfirmationTimeout, clock);
                using var linked = CancellationTokenSource.CreateLinkedTokenSource(token, timeout.Token);
                var outcome = await ConfirmOnceAsync(confirmation, linked.Token).ConfigureAwait(false);

                if (outcome is not null)
                    return outcome;
            }
            catch (Exception exception) when (!token.IsCancellationRequested)
            {
                OutboxLog.ConfirmationFailed(logger, result.Message.Id, exception);
            }

            if (attempt < options.ConfirmationRetryAttempts)
                await Task.Delay(retryDelay.ForAttempt(attempt), clock, token).ConfigureAwait(false);
        }

        return new(1, 0, 0, 1);
    }

    private ConfirmationContext CreateConfirmation(OutboxProcessingResult result)
    {
        var message = result.Message;
        var attempts = message.Attempts + 1;
        var terminal = result.Terminal || attempts >= options.MaximumAttempts;
        var completedAt = clock.GetUtcNow().UtcDateTime;
        var retryAt = completedAt + retryDelay.ForAttempt(attempts);
        var nextAttempt = DateTimeOffset.FromUnixTimeMilliseconds(new DateTimeOffset(retryAt).ToUnixTimeMilliseconds()).UtcDateTime;

        return new(result, nextAttempt, terminal);
    }

    private async ValueTask<OutboxDispatchResult?> ConfirmOnceAsync(ConfirmationContext confirmation, CancellationToken token)
    {
        var message = confirmation.Result.Message;
        var scope = scopes.CreateAsyncScope();
        await using var disposal = scope.ConfigureAwait(false);
        var store = scope.ServiceProvider.GetRequiredService<IOutboxStore>();
        var executionStore = (IOutboxExecutionStore)store;
        var state = await executionStore.ReadExecutionAsync(message.Id, token).ConfigureAwait(false);

        if (state is null || state.LeaseToken != message.LeaseToken!.Value)
        {
            // A terminal observation stops recovery; it never authorizes a write for an old acquisition.
            var applied = WasApplied(state, confirmation);

            return Outcome(applied, confirmation, store.GetType().Name);
        }

        if (state.LeaseUntilUtc.GetValueOrDefault() <= OwnerNow)
            return Outcome(false, confirmation, store.GetType().Name);

        if (options.EnableLeaseRenewal && !await executionStore.RenewAsync(message.Id, message.LeaseToken.Value,
            OwnerNow, options.LeaseDuration, token).ConfigureAwait(false))
            return null;

        return await PersistResultAsync(confirmation, store, token).ConfigureAwait(false);
    }

    private async ValueTask<OutboxDispatchResult?> PersistResultAsync(ConfirmationContext confirmation, IOutboxStore store, CancellationToken token)
    {
        var result = confirmation.Result;
        var message = result.Message;
        var now = OwnerNow;
        var started = Stopwatch.GetTimestamp();

        try
        {
            var saved = result.ErrorCode is null
                ? await store.CompleteAsync(message.Id, message.LeaseToken!.Value, now, now + options.ProcessedRetention, token).ConfigureAwait(false)
                : await store.FailAsync(message.Id, message.LeaseToken!.Value, now, confirmation.NextAttemptAtUtc, result.ErrorCode, confirmation.Terminal, token).ConfigureAwait(false);

            return saved ? Outcome(true, confirmation, store.GetType().Name) : null;
        }
        finally
        {
            OutboxTelemetry.StoreDuration.Record(Stopwatch.GetElapsedTime(started).TotalSeconds,
                new KeyValuePair<string, object?>("provider", store.GetType().Name), new("operation", result.ErrorCode is null ? "complete" : "fail"));
        }
    }

    private static bool WasApplied(OutboxMessage? state, ConfirmationContext confirmation)
    {
        if (state is null)
            return false;

        var result = confirmation.Result;

        if (result.ErrorCode is null)
            return state.Status == OutboxStatus.Processed;

        return state.Status == OutboxStatus.Error && state.LeaseToken is null && state.Attempts == result.Message.Attempts + 1 &&
            state.LastErrorCode == result.ErrorCode && state.NextAttemptAtUtc == confirmation.NextAttemptAtUtc;
    }

    private static OutboxDispatchResult Outcome(bool saved, ConfirmationContext confirmation, string provider)
    {
        var result = confirmation.Result;

        OutboxTelemetry.RecordConfirmation(saved, result.ErrorCode is null, confirmation.Terminal, provider, result.Message.DestinationKind.ToString());

        return new(1, saved && result.ErrorCode is null ? 1 : 0, saved && result.ErrorCode is not null ? 1 : 0, saved ? 0 : 1);
    }
}
