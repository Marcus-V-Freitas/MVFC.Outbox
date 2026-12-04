using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Handlers;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Transport;

namespace MVFC.Outbox.Processing.Execution;

/// <summary>Routes a message to its transport or handler and owns the delivery scope.</summary>
internal sealed class OutboxDelivery(ProcessingContext context)
{
    private readonly ProcessingContext _context = context;

    internal async ValueTask<OutboxProcessingResult> ExecuteAsync(OutboxMessage message, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();

        var scope = _context.Scopes.CreateAsyncScope();

        try
        {
            return await RouteAsync(message, scope.ServiceProvider, token).ConfigureAwait(false);
        }
        finally
        {
            try
            {
                await scope.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                _context.Logger.ScopeDisposalFailed(message.Id, exception);
            }
        }
    }

    private async ValueTask<OutboxProcessingResult> RouteAsync(OutboxMessage message, IServiceProvider services, CancellationToken token)
    {
        if (message.DestinationKind == OutboxDestinationKind.Handler)
            return await HandleAsync(message, services.GetService<OutboxHandlerRegistry>(), token).ConfigureAwait(false);

        if (message.DestinationKind != OutboxDestinationKind.Transport)
            return new OutboxProcessingResult(message, "DestinationKindInvalid", true);

        var currentTransport = services.GetService<IOutboxTransport>();

        if (currentTransport is null)
            return new OutboxProcessingResult(message, "TransportNotConfigured", true);

        if (!_context.Options.Topics.TryGetValue(message.EventType, out var topic))
            return new OutboxProcessingResult(message, "TopicMappingMissing", true);

        await currentTransport.PublishAsync(message, topic, token).ConfigureAwait(false);

        return new OutboxProcessingResult(message);
    }

    private async ValueTask<OutboxProcessingResult> HandleAsync(OutboxMessage message, OutboxHandlerRegistry? handlers, CancellationToken token)
    {
        if (!_context.Options.HandlerRoutes.TryGetValue(message.EventType, out var alias) ||
            !string.Equals(alias, message.MessageType, StringComparison.Ordinal))
            return new OutboxProcessingResult(message, "HandlerRouteMappingMissing", true);

        if (message.SchemaVersion != 1)
            return new OutboxProcessingResult(message, "HandlerSchemaVersionUnsupported", true);

        if (handlers is null || !await handlers.TryExecuteAsync(message, token).ConfigureAwait(false))
            return new OutboxProcessingResult(message, "HandlerMappingMissing", true);

        return new OutboxProcessingResult(message);
    }
}
