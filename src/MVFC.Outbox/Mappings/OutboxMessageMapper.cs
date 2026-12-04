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
    private readonly AggregateRegistry _aggregates = aggregates;

    private readonly OutboxOptions _options = options;

    internal List<OutboxMessage> Map(OutboxEnqueueContext context)
    {
        var totalMessages = context.Publication.Entities.Count * context.TopicIds.Count;

        List<OutboxMessage> messages = [with(totalMessages)];

        for (var i = 0; i < context.Publication.Entities.Count; i++)
        {
            var entity = PrepareEntity(context, i);

            for (var t = 0; t < context.TopicIds.Count; t++)
                messages.Add(CreateMessage(context, entity, i, t));
        }

        return messages;
    }

    private PreparedEntity PrepareEntity(OutboxEnqueueContext request, int index)
    {
        var publication = request.Publication;

        var entity = publication.Entities[index] ?? throw new ArgumentException("A batch cannot contain null entities.", nameof(request));

        var mapping = _aggregates.Get(entity.GetType());

        if (publication.DestinationKind == OutboxDestinationKind.Handler &&
            request.TopicIds.Any(topicId => !string.Equals(request.Destinations[topicId], mapping.AggregateType, StringComparison.Ordinal)))
        {
            throw new ArgumentException("The handler route does not match the entity's registered type alias.", nameof(request));
        }

        var aggregateId = mapping.GetId(entity);

        if (string.IsNullOrWhiteSpace(aggregateId) || aggregateId.Length > 256)
            throw new ArgumentException("The aggregate ID must contain between 1 and 256 characters.", nameof(request));

        var payload = JsonSerializer.Serialize(entity, entity.GetType(), JsonSerializerOptions.Web);

        if (Encoding.UTF8.GetByteCount(payload) > _options.MaximumPayloadBytes)
            throw new ArgumentException("The serialized payload exceeds the configured byte limit.", nameof(request));

        return new PreparedEntity(aggregateId, mapping, payload);
    }

    private static OutboxMessage CreateMessage(OutboxEnqueueContext context, PreparedEntity entity, int entityIndex, int topicIndex) => new OutboxMessage()
    {
        Id = context.Publication.MessageIds?[entityIndex * context.TopicIds.Count + topicIndex] ?? Guid.NewGuid(),
        EventType = context.TopicIds[topicIndex],
        DestinationKind = context.Publication.DestinationKind,
        AggregateId = entity.AggregateId,
        AggregateType = entity.Mapping.AggregateType,
        MessageType = entity.Mapping.AggregateType,
        Payload = entity.Payload,
        ProjectId = context.Publication.ProjectId,
        Attributes = context.AttributesJson,
        Priority = context.Publication.Priority,
        CreatedAtUtc = context.CreatedAtUtc,
        QueuedAtUtc = context.CreatedAtUtc,
        NextAttemptAtUtc = context.CreatedAtUtc,
    };
}
