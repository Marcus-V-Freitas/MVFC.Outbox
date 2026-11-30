using MVFC.Outbox.Messages;

namespace MVFC.Outbox.Publishing;

public sealed record OutboxEnqueueRequest(
    IReadOnlyList<object> Entities, IReadOnlyList<Guid> TopicIds, int Priority = 0,
    IReadOnlyList<Guid>? MessageIds = null)
{
    public OutboxDestinationKind DestinationKind { get; init; }

    public string? ProjectId { get; init; }

    public IReadOnlyDictionary<string, string>? Attributes { get; init; }
}
