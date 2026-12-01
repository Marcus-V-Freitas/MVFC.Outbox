using MVFC.Outbox.Messages;
using MongoDB.Driver;

namespace MVFC.Outbox.MongoDB.Mappings;

internal static class OutboxIndexMapping
{
    internal static CreateIndexModel<OutboxMessage>[] CreateIndexes()
    {
        var keys = Builders<OutboxMessage>.IndexKeys;

        return
        [
            new(keys.Ascending(x => x.Status).Ascending(x => x.IsTerminal).Ascending(x => x.NextAttemptAtUtc).Descending(x => x.Priority).Ascending(x => x.QueuedAtUtc), new() { Name = "ix_outbox_dispatch" }),
            new(keys.Ascending(x => x.AggregateType).Ascending(x => x.AggregateId), new() { Name = "ix_outbox_aggregate" }),
            new(keys.Ascending(x => x.LeaseUntilUtc), new() { Name = "ix_outbox_lease" }),
            new(keys.Ascending(x => x.ExpiresAtUtc), new() { Name = "ix_outbox_ttl", ExpireAfter = TimeSpan.Zero }),
        ];
    }
}
