using MVFC.Outbox.Messages;
using MVFC.Outbox.MongoDB.Mappings;
using MongoDB.Bson.Serialization;

namespace MVFC.Outbox.MongoDB;

public static class MongoOutboxSerialization
{
    private static readonly Lock _sync = new();

    public static void Register()
    {
        lock (_sync)
        {
            if (BsonClassMap.IsClassMapRegistered(typeof(OutboxMessage)))
                return;

            BsonClassMap.RegisterClassMap<OutboxMessage>(OutboxMessageBsonMapping.Configure);
        }
    }
}
