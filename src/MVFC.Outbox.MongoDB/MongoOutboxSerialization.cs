using MongoDB.Bson.Serialization;
using MVFC.Outbox.Messages;
using MVFC.Outbox.MongoDB.Mappings;

namespace MVFC.Outbox.MongoDB;

public static class MongoOutboxSerialization
{
    private static readonly Lock _sync = new Lock();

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
