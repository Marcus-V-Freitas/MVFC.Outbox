namespace MVFC.Outbox.Aggregates;

public sealed record AggregateMapping(string AggregateType, Func<object, string> GetId);
