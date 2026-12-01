using MVFC.Outbox.Messages;

namespace MVFC.Outbox.Publishing;

/// <summary>An immutable description of one enqueue operation.</summary>
public sealed class OutboxMessageBuilder
{
    private readonly IOutboxPublisher _publisher;

    private readonly OutboxEnqueueRequest _request;

    internal OutboxMessageBuilder(IOutboxPublisher publisher, OutboxEnqueueRequest request)
    {
        _publisher = publisher;
        _request = request;
    }

    public OutboxMessageBuilder To(params IEnumerable<Guid> topicIds) =>
        WithDestinations(topicIds, OutboxDestinationKind.Transport);

    public OutboxMessageBuilder ToHandler(params IEnumerable<Guid> routeIds) =>
        WithDestinations(routeIds, OutboxDestinationKind.Handler);

    private OutboxMessageBuilder WithDestinations(IEnumerable<Guid> destinationIds, OutboxDestinationKind kind)
    {
        ArgumentNullException.ThrowIfNull(destinationIds);

        return new OutboxMessageBuilder(_publisher, _request with
        {
            TopicIds = [.. destinationIds],
            DestinationKind = kind,
        });
    }

    /// <summary>Overrides the transport's default project for this publication. Null restores the default.</summary>
    public OutboxMessageBuilder WithProjectId(string? projectId) =>
        new OutboxMessageBuilder(_publisher, _request with
        {
            ProjectId = projectId,
        });

    /// <summary>Snapshots the supplied custom attributes for every message in this operation.</summary>
    public OutboxMessageBuilder WithAttributes(IReadOnlyDictionary<string, string>? attributes) =>
        new OutboxMessageBuilder(_publisher, _request with
        {
            Attributes = attributes?.ToDictionary(pair => pair.Key, pair => pair.Value, StringComparer.Ordinal),
        });

    public OutboxMessageBuilder WithPriority(int priority) =>
        new OutboxMessageBuilder(_publisher, _request with
        {
            Priority = priority,
        });

    public OutboxMessageBuilder WithMessageIds(params Guid[] messageIds) =>
        new OutboxMessageBuilder(_publisher, _request with
        {
            MessageIds = [.. messageIds],
        });

    public ValueTask<OutboxReceipt> EnqueueAsync(CancellationToken cancellationToken = default) =>
        _publisher.EnqueueAsync(_request, cancellationToken);
}
