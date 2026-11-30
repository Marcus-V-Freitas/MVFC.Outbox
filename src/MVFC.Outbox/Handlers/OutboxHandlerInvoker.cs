using MVFC.Outbox.Messages;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;

namespace MVFC.Outbox.Handlers;

internal static class OutboxHandlerInvoker
{
    public static ValueTask InvokeAsync<TMessage, THandler>(
        IServiceProvider services,
        OutboxMessage envelope,
        CancellationToken cancellationToken)
        where THandler : class, IOutboxHandler<TMessage>
    {
        var message = JsonSerializer.Deserialize<TMessage>(envelope.Payload, JsonSerializerOptions.Web)
            ?? throw new JsonException("The Outbox payload cannot be null.");

        OutboxHandlerContext<TMessage> context = new(
            envelope.Id,
            envelope.TopicId,
            envelope.AggregateId,
            envelope.AggregateType,
            envelope.Attempts + 1,
            message)
        {
            ProjectId = envelope.ProjectId,
            Attributes = envelope.AttributesJson is null
                ? []
                : JsonSerializer.Deserialize<Dictionary<string, string>>(envelope.AttributesJson)
                    ?? throw new JsonException("Outbox attributes cannot be null."),
        };

        return services.GetRequiredService<THandler>().HandleAsync(context, cancellationToken);
    }
}
