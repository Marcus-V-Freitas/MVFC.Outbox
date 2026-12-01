using System.Text;
using System.Text.Json;
using MVFC.Outbox.Messages;
using Wolverine;

namespace MVFC.Outbox.Wolverine.Mappings;

internal static class OutboxEnvelopeMapper
{
    internal static Envelope Map(OutboxMessage message, Uri destination)
    {
        var envelope = new Envelope()
        {
            Id = message.Id,
            Data = Encoding.UTF8.GetBytes(message.Payload),
            MessageType = message.MessageType,
            ContentType = "application/json",
            Destination = destination,
            DeduplicationId = message.Id.ToString("D"),
            CorrelationId = message.Id.ToString("D"),
        };

        AddHeaders(envelope, message);

        return envelope;
    }

    private static void AddHeaders(Envelope envelope, OutboxMessage message)
    {
        if (message.AttributesJson is not null)
        {
            var attributes = JsonSerializer.Deserialize<Dictionary<string, string>>(message.AttributesJson)
                ?? throw new JsonException("Outbox attributes cannot be null.");

            foreach (var attribute in attributes)
                envelope.Headers[attribute.Key] = attribute.Value;
        }

        envelope.Headers["outbox-message-id"] = message.Id.ToString("D");
        envelope.Headers["outbox-topic-id"] = message.TopicId.ToString("D");
        envelope.Headers["aggregate-id"] = message.AggregateId;
        envelope.Headers["aggregate-type"] = message.AggregateType;
        envelope.Headers["schema-version"] = message.SchemaVersion.ToString(System.Globalization.CultureInfo.InvariantCulture);
    }
}
