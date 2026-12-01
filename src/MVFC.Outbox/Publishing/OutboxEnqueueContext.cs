namespace MVFC.Outbox.Publishing;

internal sealed record OutboxEnqueueContext(
    OutboxEnqueueRequest Request, IReadOnlyList<Guid> TopicIds, IDictionary<Guid, string> Destinations,
    string? AttributesJson, DateTime CreatedAtUtc);
