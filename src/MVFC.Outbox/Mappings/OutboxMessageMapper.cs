using System.Text;
using System.Text.Json;
using MVFC.Outbox.Aggregates;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Mappings.Models;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Publishing;

namespace MVFC.Outbox.Mappings;

/// <summary>Serializes each entity once and maps its configured destinations to stored messages.</summary>
internal sealed class OutboxMessageMapper(AggregateRegistry aggregates, OutboxOptions options)
{
    internal List<OutboxMessage> Map(OutboxEnqueueContext context)
    {
        var totalMessages = context.Request.Entities.Count * context.TopicIds.Count;
        List<OutboxMessage> messages = [with(totalMessages)];

        for (var i = 0; i < context.Request.Entities.Count; i++)
        {
            var entity = PrepareEntity(context, i);

            for (var t = 0; t < context.TopicIds.Count; t++)
                messages.Add(CreateMessage(context, entity, i, t));
        }

        return messages;
    }

    private PreparedEntity PrepareEntity(OutboxEnqueueContext request, int index)
    {
        var entity = request.Request.Entities[index] ?? throw new ArgumentException("A batch cannot contain null entities.", nameof(request));
        var mapping = aggregates.Get(entity.GetType());

        ValidateHandlerRoute(request, mapping);

        var aggregateId = GetAggregateId(entity, mapping);
        var payload = SerializePayload(entity);

        return new(aggregateId, mapping, payload);
    }

    private static void ValidateHandlerRoute(OutboxEnqueueContext request, AggregateMapping mapping)
    {
        if (request.Request.DestinationKind == OutboxDestinationKind.Handler &&
            request.TopicIds.Any(topicId => !string.Equals(request.Destinations[topicId], mapping.AggregateType, StringComparison.Ordinal)))
        {
            throw new ArgumentException("The handler route does not match the entity's registered type alias.", nameof(request));
        }
    }

    private static string GetAggregateId(object request, AggregateMapping mapping)
    {
        var aggregateId = mapping.GetId(request);

        if (string.IsNullOrWhiteSpace(aggregateId) || aggregateId.Length > 256)
            throw new ArgumentException("The aggregate ID must contain between 1 and 256 characters.", nameof(request));

        return aggregateId;
    }

    private string SerializePayload(object request)
    {
        var payload = JsonSerializer.Serialize(request, request.GetType(), JsonSerializerOptions.Web);

        if (Encoding.UTF8.GetByteCount(payload) > options.MaximumPayloadBytes)
            throw new ArgumentException("The serialized payload exceeds the configured byte limit.", nameof(request));

        return payload;
    }

    private static OutboxMessage CreateMessage(OutboxEnqueueContext context, PreparedEntity entity, int entityIndex, int topicIndex) => new()
    {
        Id = context.Request.MessageIds?[entityIndex * context.TopicIds.Count + topicIndex] ?? Guid.NewGuid(),
        TopicId = context.TopicIds[topicIndex],
        DestinationKind = context.Request.DestinationKind,
        AggregateId = entity.AggregateId,
        AggregateType = entity.Mapping.AggregateType,
        MessageType = entity.Mapping.AggregateType,
        Payload = entity.Payload,
        ProjectId = context.Request.ProjectId,
        AttributesJson = context.AttributesJson,
        Priority = context.Request.Priority,
        CreatedAtUtc = context.CreatedAtUtc,
        QueuedAtUtc = context.CreatedAtUtc,
        NextAttemptAtUtc = context.CreatedAtUtc,
    };
}
