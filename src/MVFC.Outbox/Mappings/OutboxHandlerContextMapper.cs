using System.Text.Json;
using MVFC.Outbox.Handlers;
using MVFC.Outbox.Messages;

namespace MVFC.Outbox.Mappings;

internal static class OutboxHandlerContextMapper
{
    internal static OutboxHandlerContext<TMessage> Map<TMessage>(OutboxMessage envelope)
    {
        var message = JsonSerializer.Deserialize<TMessage>(envelope.Payload, JsonSerializerOptions.Web)
            ?? throw new JsonException("The Outbox payload cannot be null.");

        return new OutboxHandlerContext<TMessage>(
            envelope.Id,
            envelope.EventType,
            envelope.AggregateId,
            envelope.AggregateType,
            envelope.RetryCount + 1,
            message)
        {
            ProjectId = envelope.ProjectId,
            Attributes = envelope.Attributes is null
                ? []
                : JsonSerializer.Deserialize<Dictionary<string, string>>(envelope.Attributes)
                    ?? throw new JsonException("Outbox attributes cannot be null."),
        };
    }
}
