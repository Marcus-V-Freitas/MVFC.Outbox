using MongoDB.Driver;
using MVFC.Outbox.Messages;

namespace MVFC.Outbox.MongoDB.Mappings;

internal static class OutboxIndexMapping
{
    internal static CreateIndexModel<OutboxMessage>[] CreateIndexes()
    {
        var keys = Builders<OutboxMessage>.IndexKeys;

        return
        [
            new CreateIndexModel<OutboxMessage>(keys.Ascending(x => x.Status).Ascending(x => x.IsTerminal).Ascending(x => x.NextAttemptAtUtc).Descending(x => x.Priority).Ascending(x => x.QueuedAtUtc), new CreateIndexOptions() { Name = "ix_outbox_dispatch" }),
            new CreateIndexModel<OutboxMessage>(keys.Ascending(x => x.Status).Descending(x => x.Priority).Ascending(x => x.QueuedAtUtc).Ascending(x => x.Id).Ascending(x => x.IsTerminal), new CreateIndexOptions() { Name = "ix_outbox_ready" }),
            new CreateIndexModel<OutboxMessage>(keys.Descending(x => x.Status).Descending(x => x.Priority).Ascending(x => x.QueuedAtUtc).Ascending(x => x.Id).Ascending(x => x.IsTerminal), new CreateIndexOptions() { Name = "ix_outbox_retry" }),
            new CreateIndexModel<OutboxMessage>(keys.Ascending(x => x.AggregateType).Ascending(x => x.AggregateId), new CreateIndexOptions() { Name = "ix_outbox_aggregate" }),
            new CreateIndexModel<OutboxMessage>(keys.Ascending(x => x.LeaseUntilUtc), new CreateIndexOptions() { Name = "ix_outbox_lease" }),
            new CreateIndexModel<OutboxMessage>(keys.Ascending(x => x.ExpiresAtUtc), new CreateIndexOptions() { Name = "ix_outbox_ttl", ExpireAfter = TimeSpan.Zero }),
        ];
    }
}
