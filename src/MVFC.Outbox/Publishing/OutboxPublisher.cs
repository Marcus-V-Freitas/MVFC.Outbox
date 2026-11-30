using MVFC.Outbox.Aggregates;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using System.Text;
using System.Text.Json;

namespace MVFC.Outbox.Publishing;

public sealed class OutboxPublisher(
    IOutboxStore store, AggregateRegistry aggregates, OutboxOptions options, TimeProvider timeProvider)
    : IOutboxPublisher
{
    public async ValueTask<OutboxReceipt> EnqueueAsync(OutboxEnqueueRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        if (request.Entities is null)
            throw new ArgumentException("Entities are required.", nameof(request));

        cancellationToken.ThrowIfCancellationRequested();

        var topicIds = request.TopicIds ?? throw new ArgumentException("Topic IDs are required.", nameof(request));
        var destinations = ValidateDestination(request, topicIds);
        ValidateBatch(request, topicIds.Count);
        ValidateMessageIds(request, topicIds.Count);
        var attributesJson = SerializeMetadata(request);
        var messages = CreateMessages(request, topicIds, destinations, attributesJson);

        var state = await store.StageAsync(messages, cancellationToken).ConfigureAwait(false);

        var counter = state == OutboxWriteState.Persisted ? OutboxTelemetry.Enqueued : OutboxTelemetry.Staged;
        counter.Add(messages.Count, new KeyValuePair<string, object?>("provider", store.GetType().Name));

        return new([.. messages.Select(x => x.Id)], state);
    }

    private IDictionary<Guid, string> ValidateDestination(OutboxEnqueueRequest request, IReadOnlyList<Guid> topicIds)
    {
        if (!Enum.IsDefined(request.DestinationKind))
            throw new ArgumentOutOfRangeException(nameof(request), "Choose a supported destination kind.");

        if (topicIds.Count == 0 || topicIds.Distinct().Count() != topicIds.Count)
            throw new ArgumentException("Supply at least one distinct destination GUID.", nameof(request));

        var destinations = request.DestinationKind == OutboxDestinationKind.Handler
            ? options.HandlerRoutes
            : options.Topics;

        if (topicIds.Any(topicId => !destinations.ContainsKey(topicId)))
            throw new ArgumentException("The destination GUID is not configured.", nameof(request));

        return destinations;

    }

    private void ValidateBatch(OutboxEnqueueRequest request, int topicCount)
    {
        if (request.Entities.Count == 0 || (long)request.Entities.Count * topicCount > options.MaximumEnqueueBatchSize)
            throw new ArgumentOutOfRangeException(nameof(request), "The batch must be nonempty and within the configured limit.");
    }

    private List<OutboxMessage> CreateMessages(
        OutboxEnqueueRequest request,
        IReadOnlyList<Guid> topicIds,
        IDictionary<Guid, string> destinations,
        string? attributesJson)
    {
        var now = timeProvider.GetUtcNow().UtcDateTime;
        var totalMessages = request.Entities.Count * topicIds.Count;
        List<OutboxMessage> messages = [with(totalMessages)];

        for (var i = 0; i < request.Entities.Count; i++)
        {
            var entity = request.Entities[i] ?? throw new ArgumentException("A batch cannot contain null entities.", nameof(request));
            var mapping = aggregates.Get(entity.GetType());

            if (request.DestinationKind == OutboxDestinationKind.Handler &&
                topicIds.Any(topicId => !string.Equals(destinations[topicId], mapping.AggregateType, StringComparison.Ordinal)))
            {
                throw new ArgumentException("The handler route does not match the entity's registered type alias.", nameof(request));
            }

            var aggregateId = mapping.GetId(entity);

            if (string.IsNullOrWhiteSpace(aggregateId) || aggregateId.Length > 256)
                throw new ArgumentException("The aggregate ID must contain between 1 and 256 characters.", nameof(request));

            var payload = JsonSerializer.Serialize(entity, entity.GetType(), JsonSerializerOptions.Web);

            if (Encoding.UTF8.GetByteCount(payload) > options.MaximumPayloadBytes)
                throw new ArgumentException("The serialized payload exceeds the configured byte limit.", nameof(request));

            for (var t = 0; t < topicIds.Count; t++)
            {
                messages.Add(new()
                {
                    Id = request.MessageIds?[i * topicIds.Count + t] ?? Guid.NewGuid(),
                    TopicId = topicIds[t],
                    DestinationKind = request.DestinationKind,
                    AggregateId = aggregateId,
                    AggregateType = mapping.AggregateType,
                    MessageType = mapping.AggregateType,
                    Payload = payload,
                    ProjectId = request.ProjectId,
                    AttributesJson = attributesJson,
                    Priority = request.Priority,
                    CreatedAtUtc = now,
                    QueuedAtUtc = now,
                    NextAttemptAtUtc = now,
                });
            }
        }

        return messages;
    }

    private static string? SerializeMetadata(OutboxEnqueueRequest request)
    {
        if (request.ProjectId is not null &&
            (string.IsNullOrWhiteSpace(request.ProjectId) || request.ProjectId.Length > 256))
        {
            throw new ArgumentException("ProjectId must contain between 1 and 256 characters when provided.", nameof(request));
        }

        if (request.Attributes is null)
            return null;

        foreach (var attribute in request.Attributes)
        {
            if (string.IsNullOrWhiteSpace(attribute.Key) || attribute.Value is null)
                throw new ArgumentException("Attribute keys must be nonempty and values cannot be null.", nameof(request));

            if (attribute.Key is "outbox-message-id" or "outbox-topic-id" or "aggregate-id" or "aggregate-type" or "schema-version")
                throw new ArgumentException("Custom attributes cannot overwrite Outbox metadata.", nameof(request));
        }
        return JsonSerializer.Serialize(request.Attributes);
    }

    private static void ValidateMessageIds(OutboxEnqueueRequest request, int topicCount)
    {
        if (request.MessageIds is not null &&
            (request.MessageIds.Count != request.Entities.Count * topicCount || request.MessageIds.Any(x => x == Guid.Empty) ||
             request.MessageIds.Distinct().Count() != request.MessageIds.Count))
        {
            throw new ArgumentException("Supply one nonempty, distinct message ID per entity and topic.", nameof(request));
        }
    }
}
