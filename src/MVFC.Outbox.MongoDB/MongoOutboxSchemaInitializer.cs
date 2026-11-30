using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MongoDB.Driver;

namespace MVFC.Outbox.MongoDB;

public sealed class MongoOutboxSchemaInitializer(IMongoClient client, MongoOutboxOptions options) : IOutboxSchemaInitializer
{
    public async ValueTask InitializeAsync(CancellationToken cancellationToken = default)
    {
        MongoOutboxSerialization.Register();

        var collection = client.GetDatabase(options.DatabaseName).GetCollection<OutboxMessage>(options.CollectionName);
        var keys = Builders<OutboxMessage>.IndexKeys;

        CreateIndexModel<OutboxMessage>[] indexes =
        [
            new(keys.Ascending(x => x.Status).Ascending(x => x.IsTerminal).Ascending(x => x.NextAttemptAtUtc).Descending(x => x.Priority).Ascending(x => x.QueuedAtUtc), new() { Name = "ix_outbox_dispatch" }),
            new(keys.Ascending(x => x.AggregateType).Ascending(x => x.AggregateId), new() { Name = "ix_outbox_aggregate" }),
            new(keys.Ascending(x => x.LeaseUntilUtc), new() { Name = "ix_outbox_lease" }),
            new(keys.Ascending(x => x.ExpiresAtUtc), new() { Name = "ix_outbox_ttl", ExpireAfter = TimeSpan.Zero }),
        ];
        await collection.Indexes.CreateManyAsync(indexes, cancellationToken).ConfigureAwait(false);
    }
}
