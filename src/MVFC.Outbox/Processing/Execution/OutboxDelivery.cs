using MVFC.Outbox.Configuration;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Handlers;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace MVFC.Outbox.Processing.Execution;

/// <summary>Routes a message to its transport or handler and owns the delivery scope.</summary>
internal sealed class OutboxDelivery(
    OutboxOptions options, IOutboxTransport? transport, OutboxHandlerRegistry? handlers,
    IServiceScopeFactory? scopes, ILogger logger)
{
    internal async ValueTask<OutboxProcessingResult> ExecuteAsync(OutboxMessage message, CancellationToken token)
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
            try
            {
                await scope.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                OutboxLog.ScopeDisposalFailed(logger, message.Id, exception);
            }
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
