using System.Diagnostics;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Messages;

namespace MVFC.Outbox.Processing.Execution;

/// <summary>Executes one message with its own service scope and cooperative deadline.</summary>
internal sealed class OutboxMessageProcessor(ProcessingContext context, OutboxDelivery delivery, string provider)
{
    private readonly ProcessingContext _context = context;

    private readonly OutboxDelivery _delivery = delivery;

    private readonly string _provider = provider;

    internal async Task<OutboxProcessingResult> ProcessAsync(OutboxMessage message, CancellationToken token, bool renewable = false)
    {
        if (message.LeaseToken is null)
            throw new InvalidOperationException("The persistence returned an unreserved message.");

        var duration = GetTimeout(message, renewable);

        if (duration is null)
            return new OutboxProcessingResult(message, "LeaseBudgetExhausted");

        using var timeout = new CancellationTokenSource(duration.Value, _context.Clock);

        using var linked = CancellationTokenSource.CreateLinkedTokenSource(token, timeout.Token);

        using var activity = OutboxTelemetry.ActivitySource.StartActivity("outbox.process");

        var tags = OutboxTelemetry.Tags(_provider, message.DestinationKind.ToString());

        var started = Stopwatch.GetTimestamp();

        OutboxTelemetry.Attempts.Add(1, tags);
        OutboxTelemetry.Inflight.Add(1, tags);

        try
        {
            return await _delivery.ExecuteAsync(message, linked.Token).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            if (!linked.IsCancellationRequested)
                _context.Logger.PublicationFailed(message.Id, message.EventType, exception);

            return CreateFailure(message, exception, token, timeout.Token);
        }
        finally
        {
            if (timeout.IsCancellationRequested && !token.IsCancellationRequested)
                OutboxTelemetry.Timeout.Add(1, tags);

            OutboxTelemetry.Inflight.Add(-1, tags);
            OutboxTelemetry.ProcessingDuration.Record(Stopwatch.GetElapsedTime(started).TotalSeconds, tags);
        }
    }

    private TimeSpan? GetTimeout(OutboxMessage message, bool renewable)
    {
        var duration = message.DestinationKind == OutboxDestinationKind.Handler
            ? _context.Options.HandlerTimeout
            : _context.Options.PublishTimeout;

        var remaining = message.LeaseUntilUtc is { } lease
            ? lease - _context.Clock.GetUtcNow().UtcDateTime - _context.Options.ConfirmationTimeout
            : duration;

        if (remaining <= TimeSpan.Zero)
            return null;

        return !renewable && remaining < duration ? remaining : duration;
    }

    private OutboxProcessingResult CreateFailure(
        OutboxMessage message, Exception exception, CancellationToken execution, CancellationToken timeout)
    {
        var kind = ClassifyFailure(message, exception);

        var code = exception.GetType().Name;

        if (timeout.IsCancellationRequested)
            code = "ExecutionTimeout";

        if (execution.IsCancellationRequested)
            code = "ExecutionStopped";

        return new OutboxProcessingResult(message, code, kind == OutboxFailureKind.Permanent,
            execution.IsCancellationRequested || timeout.IsCancellationRequested || kind == OutboxFailureKind.Uncertain);
    }

    private OutboxFailureKind ClassifyFailure(OutboxMessage message, Exception exception)
    {
        try
        {
            return _context.Options.FailureClassifier?.Invoke(exception) ?? OutboxFailureKind.Transient;
        }
        catch (Exception classifierException)
        {
            _context.Logger.FailureClassificationFailed(message.Id, classifierException);

            return OutboxFailureKind.Transient;
        }
    }
}
