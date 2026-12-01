using MVFC.Outbox.Aggregates;

namespace MVFC.Outbox.Mappings.Models;

internal sealed record PreparedEntity(string AggregateId, AggregateMapping Mapping, string Payload);
