using MVFC.Outbox.Messages;
using MVFC.Outbox.MongoDB.Mappings;
using MVFC.Outbox.Persistence;
using MongoDB.Driver;

namespace MVFC.Outbox.MongoDB;

public sealed class MongoOutboxSchemaInitializer(IMongoClient client, MongoOutboxOptions options) : IOutboxSchemaInitializer
{
    public async ValueTask InitializeAsync(CancellationToken cancellationToken = default)
    {
        MongoOutboxSerialization.Register();

        var collection = client.GetDatabase(options.DatabaseName).GetCollection<OutboxMessage>(options.CollectionName);

        await collection.Indexes.CreateManyAsync(OutboxIndexMapping.CreateIndexes(), cancellationToken).ConfigureAwait(false);
    }
}
