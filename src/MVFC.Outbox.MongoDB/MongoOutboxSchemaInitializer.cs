using MongoDB.Driver;
using MVFC.Outbox.Messages;
using MVFC.Outbox.MongoDB.Mappings;
using MVFC.Outbox.Persistence;

namespace MVFC.Outbox.MongoDB;

public sealed class MongoOutboxSchemaInitializer(IMongoClient client, MongoOutboxOptions options) : IOutboxSchemaInitializer
{
    private readonly IMongoClient _client = client;

    private readonly MongoOutboxOptions _options = options;

    public async ValueTask InitializeAsync(CancellationToken cancellationToken = default)
    {
        MongoOutboxSerialization.Register();

        var collection = _client.GetDatabase(_options.DatabaseName).GetCollection<OutboxMessage>(_options.CollectionName);

        await collection.Indexes.CreateManyAsync(OutboxIndexMapping.CreateIndexes(), cancellationToken).ConfigureAwait(false);
    }
}
