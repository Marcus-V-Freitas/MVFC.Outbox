using System.Text.Json;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Messages;

namespace MVFC.Outbox.Publishing;

/// <summary>Validates a publication before any entity is mapped or any message is staged.</summary>
internal sealed class PublicationPreparer(OutboxOptions options, TimeProvider timeProvider)
{
    private readonly OutboxOptions _options = options;

    private readonly TimeProvider _timeProvider = timeProvider;

    internal OutboxEnqueueContext Prepare(OutboxEnqueueRequest request, CancellationToken cancellationToken)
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

        return new OutboxEnqueueContext(request, topicIds, destinations, attributesJson, _timeProvider.GetUtcNow().UtcDateTime);
    }

    private IDictionary<Guid, string> ValidateDestination(OutboxEnqueueRequest request, IReadOnlyList<Guid> topicIds)
    {
        if (!Enum.IsDefined(request.DestinationKind))
            throw new ArgumentOutOfRangeException(nameof(request), "Choose a supported destination kind.");

        if (topicIds.Count == 0 || topicIds.Distinct().Count() != topicIds.Count)
            throw new ArgumentException("Supply at least one distinct destination GUID.", nameof(request));

        var destinations = request.DestinationKind == OutboxDestinationKind.Handler
            ? _options.HandlerRoutes
            : _options.Topics;

        if (topicIds.Any(topicId => !destinations.ContainsKey(topicId)))
            throw new ArgumentException("The destination GUID is not configured.", nameof(request));

        return destinations;
    }

    private void ValidateBatch(OutboxEnqueueRequest request, int topicCount)
    {
        if (request.Entities.Count == 0 || (long)request.Entities.Count * topicCount > _options.MaximumEnqueueBatchSize)
            throw new ArgumentOutOfRangeException(nameof(request), "The batch must be nonempty and within the configured limit.");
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
