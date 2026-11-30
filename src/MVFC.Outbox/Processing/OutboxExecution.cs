using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using System.Diagnostics;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;

namespace MVFC.Outbox.Processing;

/// <summary>Owns one bounded pipeline slot until execution and persistence finish. Renewal and confirmation are serialized per acquisition, never across messages.</summary>
internal sealed class OutboxExecution(
    IServiceScopeFactory scopes, OutboxOptions options, TimeProvider clock, RetryDelay retryDelay,
    ILogger logger, OutboxMessageProcessor processor)
{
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

            return await ConfirmAsync(result, drain.Token).ConfigureAwait(false);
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

            if (!await RenewAsync(message, drain.Token).ConfigureAwait(false))
            {
                await execution.CancelAsync().ConfigureAwait(false);
                return false;
            }
        }

        return true;
    }

    private DateTime OwnerNow => clock.GetUtcNow().UtcDateTime + options.ClockSkewTolerance;

    private async ValueTask<bool> RenewAsync(OutboxMessage message, CancellationToken token)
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
                bool renewed;

                var scope = scopes.CreateAsyncScope();
                await using (scope.ConfigureAwait(false))
                {
                    var store = (IOutboxExecutionStore)scope.ServiceProvider.GetRequiredService<IOutboxStore>();
                    renewed = await store.RenewAsync(message.Id, message.LeaseToken!.Value, now, options.LeaseDuration, linked.Token).ConfigureAwait(false);
                }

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

    private async ValueTask<bool> ReadLeaseAsync(OutboxMessage message, CancellationToken token)
    {
        try
        {
            using CancellationTokenSource timeout = new(options.ConfirmationTimeout, clock);
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(token, timeout.Token);
            OutboxMessage? state;

            var scope = scopes.CreateAsyncScope();
            await using (scope.ConfigureAwait(false))
            {
                var store = (IOutboxExecutionStore)scope.ServiceProvider.GetRequiredService<IOutboxStore>();
                state = await store.ReadExecutionAsync(message.Id, linked.Token).ConfigureAwait(false);
            }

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

    private async ValueTask<OutboxDispatchResult> ConfirmAsync(OutboxProcessingResult result, CancellationToken token)
    {
        using var activity = OutboxTelemetry.ActivitySource.StartActivity("outbox.confirm");
        var message = result.Message;
        var attempts = message.Attempts + 1;
        var terminal = result.Terminal || attempts >= options.MaximumAttempts;
        var completedAt = clock.GetUtcNow().UtcDateTime;
        var retryAt = completedAt + retryDelay.ForAttempt(attempts);
        var nextAttempt = DateTimeOffset.FromUnixTimeMilliseconds(new DateTimeOffset(retryAt).ToUnixTimeMilliseconds()).UtcDateTime;

        for (var attempt = 1; attempt <= options.ConfirmationRetryAttempts; attempt++)
        {
            token.ThrowIfCancellationRequested();
            try
            {
                using CancellationTokenSource timeout = new(options.ConfirmationTimeout, clock);
                using var linked = CancellationTokenSource.CreateLinkedTokenSource(token, timeout.Token);
                var outcome = await ConfirmOnceAsync(result, nextAttempt, terminal, linked.Token).ConfigureAwait(false);

                if (outcome is not null)
                    return outcome;
            }
            catch (Exception exception) when (!token.IsCancellationRequested)
            {
                OutboxLog.ConfirmationFailed(logger, message.Id, exception);
            }

            if (attempt < options.ConfirmationRetryAttempts)
                await Task.Delay(retryDelay.ForAttempt(attempt), clock, token).ConfigureAwait(false);
        }

        return new(1, 0, 0, 1);
    }

    private async ValueTask<OutboxDispatchResult?> ConfirmOnceAsync(OutboxProcessingResult result,
        DateTime nextAttempt, bool terminal, CancellationToken token)
    {
        var message = result.Message;
        var scope = scopes.CreateAsyncScope();
        await using var disposal = scope.ConfigureAwait(false);
        var store = scope.ServiceProvider.GetRequiredService<IOutboxStore>();
        var executionStore = (IOutboxExecutionStore)store;
        var state = await executionStore.ReadExecutionAsync(message.Id, token).ConfigureAwait(false);

        if (state is null || state.LeaseToken != message.LeaseToken!.Value)
        {
            // A terminal observation stops recovery; it never authorizes a write for an old acquisition.
            var applied = WasApplied(state, result, nextAttempt);
            return Outcome(applied, result, terminal, store.GetType().Name);
        }

        if (state.LeaseUntilUtc.GetValueOrDefault() <= OwnerNow)
            return Outcome(false, result, terminal, store.GetType().Name);

        if (options.EnableLeaseRenewal && !await executionStore.RenewAsync(message.Id, message.LeaseToken.Value,
            OwnerNow, options.LeaseDuration, token).ConfigureAwait(false))
            return null;

        var now = OwnerNow;
        var started = Stopwatch.GetTimestamp();
        try
        {
            var saved = result.ErrorCode is null
                ? await store.CompleteAsync(message.Id, message.LeaseToken.Value, now, now + options.ProcessedRetention, token).ConfigureAwait(false)
                : await store.FailAsync(message.Id, message.LeaseToken.Value, now, nextAttempt, result.ErrorCode, terminal, token).ConfigureAwait(false);
            return saved ? Outcome(true, result, terminal, store.GetType().Name) : null;
        }
        finally
        {
            OutboxTelemetry.StoreDuration.Record(Stopwatch.GetElapsedTime(started).TotalSeconds,
                new KeyValuePair<string, object?>("provider", store.GetType().Name), new("operation", result.ErrorCode is null ? "complete" : "fail"));
        }
    }

    private static bool WasApplied(OutboxMessage? state, OutboxProcessingResult result, DateTime nextAttempt)
    {
        if (state is null)
            return false;

        if (result.ErrorCode is null)
            return state.Status == OutboxStatus.Processed;

        return state.Status == OutboxStatus.Error && state.LeaseToken is null && state.Attempts == result.Message.Attempts + 1 &&
            state.LastErrorCode == result.ErrorCode && state.NextAttemptAtUtc == nextAttempt;
    }

    private static OutboxDispatchResult Outcome(bool saved, OutboxProcessingResult result, bool terminal, string provider)
    {
        OutboxTelemetry.RecordConfirmation(saved, result.ErrorCode is null, terminal, provider, result.Message.DestinationKind.ToString());
        return new(1, saved && result.ErrorCode is null ? 1 : 0, saved && result.ErrorCode is not null ? 1 : 0, saved ? 0 : 1);
    }
}
