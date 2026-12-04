using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;

namespace MVFC.Outbox.Processing.Execution;

/// <summary>Persists a definitive execution result without running the message again.</summary>
internal sealed class OutboxConfirmation(ProcessingContext context)
{
    private readonly ProcessingContext _context = context;

    private DateTime LeaseNow => _context.Clock.GetUtcNow().UtcDateTime + _context.Options.ClockSkewTolerance;

    internal async ValueTask<OutboxDispatchResult> ConfirmAsync(OutboxProcessingResult result, CancellationToken token)
    {
        using var activity = OutboxTelemetry.ActivitySource.StartActivity("outbox.confirm");

        var confirmation = CreateConfirmation(result);

        for (var attempt = 1; attempt <= _context.Options.ConfirmationRetryAttempts; attempt++)
        {
            token.ThrowIfCancellationRequested();

            try
            {
                using var timeout = new CancellationTokenSource(_context.Options.ConfirmationTimeout, _context.Clock);

                using var linked = CancellationTokenSource.CreateLinkedTokenSource(token, timeout.Token);

                var outcome = await ConfirmOnceAsync(confirmation, linked.Token).ConfigureAwait(false);

                if (outcome is not null)
                    return outcome;
            }
            catch (Exception exception) when (!token.IsCancellationRequested)
            {
                _context.Logger.ConfirmationFailed(result.Message.Id, exception);
            }

            if (attempt < _context.Options.ConfirmationRetryAttempts)
                await Task.Delay(_context.RetryDelay.ForRecovery(attempt), _context.Clock, token).ConfigureAwait(false);
        }

        return new OutboxDispatchResult(1, 0, 0, 1);
    }

    private ConfirmationContext CreateConfirmation(OutboxProcessingResult result)
    {
        var message = result.Message;

        var attempts = message.RetryCount + 1;

        var terminal = result.Terminal || attempts >= _context.Options.MaximumAttempts;

        var completedAt = _context.Clock.GetUtcNow().UtcDateTime;

        var retryAt = completedAt + _context.RetryDelay.ForAttempt(attempts);

        var nextAttempt = DateTimeOffset.FromUnixTimeMilliseconds(new DateTimeOffset(retryAt).ToUnixTimeMilliseconds()).UtcDateTime;

        return new ConfirmationContext(result, nextAttempt, terminal);
    }

    private async ValueTask<OutboxDispatchResult?> ConfirmOnceAsync(ConfirmationContext confirmation, CancellationToken token)
    {
        var message = confirmation.Result.Message;

        var scope = _context.Scopes.CreateAsyncScope();

        await using var disposal = scope.ConfigureAwait(false);

        var persistence = (IOutboxExecutionPersistence)scope.ServiceProvider.GetRequiredService<IOutboxPersistence>();

        var state = await persistence.ReadExecutionAsync(message.Id, token).ConfigureAwait(false);

        if (state is null || state.LeaseToken != message.LeaseToken!.Value)
        {
            // A terminal observation stops recovery; it never authorizes a write for an old acquisition.
            var applied = IsAlreadySaved(state, confirmation);

            return RecordOutcome(applied, confirmation, persistence.GetType().Name);
        }

        if (state.LeaseUntilUtc.GetValueOrDefault() <= LeaseNow)
            return RecordOutcome(false, confirmation, persistence.GetType().Name);

        if (!await RenewBeforeSaveAsync(persistence, message, token).ConfigureAwait(false))
            return null;

        return await SaveResultAsync(confirmation, persistence, token).ConfigureAwait(false);
    }

    private async ValueTask<bool> RenewBeforeSaveAsync(IOutboxExecutionPersistence persistence, OutboxMessage message, CancellationToken token)
    {
        if (!_context.Options.EnableLeaseRenewal)
            return true;

        return await persistence.RenewAsync(message.Id, message.LeaseToken!.Value,
            LeaseNow, _context.Options.LeaseDuration, token).ConfigureAwait(false);
    }

    private async ValueTask<OutboxDispatchResult?> SaveResultAsync(ConfirmationContext confirmation, IOutboxPersistence persistence, CancellationToken token)
    {
        var result = confirmation.Result;

        var message = result.Message;

        var now = LeaseNow;

        var started = Stopwatch.GetTimestamp();

        try
        {
            var saved = result.ErrorCode is null
                ? await persistence.CompleteAsync(message.Id, message.LeaseToken!.Value, now, now + _context.Options.ProcessedRetention, token).ConfigureAwait(false)
                : await persistence.FailAsync(message.Id, message.LeaseToken!.Value, now, confirmation.NextAttemptAtUtc, result.ErrorCode, confirmation.Terminal, token).ConfigureAwait(false);

            return saved ? RecordOutcome(true, confirmation, persistence.GetType().Name) : null;
        }
        finally
        {
            OutboxTelemetry.PersistenceDuration.Record(Stopwatch.GetElapsedTime(started).TotalSeconds,
                new KeyValuePair<string, object?>("provider", persistence.GetType().Name), new KeyValuePair<string, object?>("operation", result.ErrorCode is null ? "complete" : "fail"));
        }
    }

    private static bool IsAlreadySaved(OutboxMessage? state, ConfirmationContext confirmation)
    {
        if (state is null)
            return false;

        var result = confirmation.Result;

        if (result.ErrorCode is null)
            return state.Status == OutboxStatus.Processed;

        return state.Status == OutboxStatus.Error && state.LeaseToken is null && state.RetryCount == result.Message.RetryCount + 1 &&
            state.Error == result.ErrorCode && state.NextAttemptAtUtc == confirmation.NextAttemptAtUtc;
    }

    private static OutboxDispatchResult RecordOutcome(bool saved, ConfirmationContext confirmation, string provider)
    {
        var result = confirmation.Result;

        OutboxTelemetry.RecordConfirmation(saved, result.ErrorCode is null, confirmation.Terminal, provider, result.Message.DestinationKind.ToString());

        return new OutboxDispatchResult(1, saved && result.ErrorCode is null ? 1 : 0, saved && result.ErrorCode is not null ? 1 : 0, saved ? 0 : 1);
    }
}
