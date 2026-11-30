namespace MVFC.Outbox.Handlers;

public sealed record OutboxHandlerContext<TMessage>(
    Guid MessageId,
    Guid RouteId,
    string AggregateId,
    string AggregateType,
    int Attempt,
    TMessage Message)
{
    public string? ProjectId { get; init; }

    public IReadOnlyDictionary<string, string> Attributes { get; init; } = new Dictionary<string, string>();
}
