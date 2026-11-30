using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Handlers;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Transport;

namespace MVFC.Outbox.Processing;

/// <summary>Executes one message with its own service scope and cooperative deadline.</summary>
internal sealed class OutboxMessageProcessor(
    OutboxOptions options, TimeProvider clock, ILogger logger, IOutboxTransport? transport,
    OutboxHandlerRegistry? handlers, IServiceScopeFactory? scopes, string provider)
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
            return await ExecuteScopedAsync(message, linked.Token).ConfigureAwait(false);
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

    private async ValueTask<OutboxProcessingResult> ExecuteScopedAsync(OutboxMessage message, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();

        if (scopes is null)
            return await ExecuteAsync(message, transport, token).ConfigureAwait(false);

        var scope = scopes.CreateAsyncScope();
        try
        {
            return await ExecuteAsync(message, scope.ServiceProvider.GetService<IOutboxTransport>(), token).ConfigureAwait(false);
        }
        finally
        {
            try { await scope.DisposeAsync().ConfigureAwait(false); }
            catch (Exception exception) { OutboxLog.ScopeDisposalFailed(logger, message.Id, exception); }
        }
    }

    private async ValueTask<OutboxProcessingResult> ExecuteAsync(OutboxMessage message, IOutboxTransport? currentTransport, CancellationToken token)
    {
        if (message.DestinationKind == OutboxDestinationKind.Handler)
            return await HandleAsync(message, token).ConfigureAwait(false);

        if (message.DestinationKind != OutboxDestinationKind.Transport)
            return new(message, "DestinationKindInvalid", true);

        if (currentTransport is null)
            return new(message, "TransportNotConfigured", true);

        if (!options.Topics.TryGetValue(message.TopicId, out var topic))
            return new(message, "TopicMappingMissing", true);

        await currentTransport.PublishAsync(message, topic, token).ConfigureAwait(false);
        return new(message);
    }

    private async ValueTask<OutboxProcessingResult> HandleAsync(OutboxMessage message, CancellationToken token)
    {
        if (!options.HandlerRoutes.TryGetValue(message.TopicId, out var alias) ||
            !string.Equals(alias, message.MessageType, StringComparison.Ordinal))
            return new(message, "HandlerRouteMappingMissing", true);

        if (message.SchemaVersion != 1)
            return new(message, "HandlerSchemaVersionUnsupported", true);

        if (handlers is null || !await handlers.TryExecuteAsync(message, token).ConfigureAwait(false))
            return new(message, "HandlerMappingMissing", true);

        return new(message);
    }
}
