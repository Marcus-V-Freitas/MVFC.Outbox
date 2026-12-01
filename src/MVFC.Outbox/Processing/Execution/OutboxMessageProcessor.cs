using System.Diagnostics;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Messages;
using Microsoft.Extensions.Logging;

namespace MVFC.Outbox.Processing.Execution;

/// <summary>Executes one message with its own service scope and cooperative deadline.</summary>
internal sealed class OutboxMessageProcessor(
    OutboxOptions options, TimeProvider clock, ILogger logger, OutboxDelivery delivery, string provider)
{
    internal async Task<OutboxProcessingResult> ProcessAsync(OutboxMessage message, CancellationToken token, bool renewable = false)
    {
        if (message.LeaseToken is null)
            throw new InvalidOperationException("The store returned an unreserved message.");

        var duration = message.DestinationKind == OutboxDestinationKind.Handler ? options.HandlerTimeout : options.PublishTimeout;
        var remaining = message.LeaseUntilUtc is { } lease ? lease - clock.GetUtcNow().UtcDateTime - options.ConfirmationTimeout : duration;

        if (remaining <= TimeSpan.Zero)
            return new(message, "LeaseBudgetExhausted");

        using CancellationTokenSource timeout = new(!renewable && remaining < duration ? remaining : duration, clock);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(token, timeout.Token);
        using var activity = OutboxTelemetry.ActivitySource.StartActivity("outbox.process");
        var tags = OutboxTelemetry.Tags(provider, message.DestinationKind.ToString());
        var started = Stopwatch.GetTimestamp();

        OutboxTelemetry.Attempts.Add(1, tags);
        OutboxTelemetry.Inflight.Add(1, tags);

        try
        {
            return await delivery.ExecuteAsync(message, linked.Token).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            if (!linked.IsCancellationRequested)
                OutboxLog.PublicationFailed(logger, message.Id, message.TopicId, exception);

            return Failure(message, exception, token, timeout.Token);
        }
        finally
        {
            if (timeout.IsCancellationRequested && !token.IsCancellationRequested)
                OutboxTelemetry.Timeout.Add(1, tags);

            OutboxTelemetry.Inflight.Add(-1, tags);
            OutboxTelemetry.ProcessingDuration.Record(Stopwatch.GetElapsedTime(started).TotalSeconds, tags);
        }
    }

    private OutboxProcessingResult Failure(OutboxMessage message, Exception exception, CancellationToken execution, CancellationToken timeout)
    {
        var kind = OutboxFailureKind.Transient;

        try
        {
            kind = options.FailureClassifier?.Invoke(exception) ?? OutboxFailureKind.Transient;
        }
        catch (Exception classifierException)
        {
            OutboxLog.FailureClassificationFailed(logger, message.Id, classifierException);
        }

        var code = exception.GetType().Name;

        if (timeout.IsCancellationRequested)
            code = "ExecutionTimeout";

        if (execution.IsCancellationRequested)
            code = "ExecutionStopped";

        return new(message, code, kind == OutboxFailureKind.Permanent,
            execution.IsCancellationRequested || timeout.IsCancellationRequested || kind == OutboxFailureKind.Uncertain);
    }
}
