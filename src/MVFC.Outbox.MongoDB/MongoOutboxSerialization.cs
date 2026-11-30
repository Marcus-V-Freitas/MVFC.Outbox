using MVFC.Outbox.Messages;
using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using MongoDB.Bson.Serialization.Serializers;

namespace MVFC.Outbox.MongoDB;

public static class MongoOutboxSerialization
{
    private static readonly Lock Sync = new();

    public static void Register()
    {
        lock (Sync)
        {
            if (BsonClassMap.IsClassMapRegistered(typeof(OutboxMessage)))
                return;

            BsonClassMap.RegisterClassMap<OutboxMessage>(map =>
            {
                map.AutoMap();
                map.MapIdMember(x => x.Id).SetSerializer(new GuidSerializer(GuidRepresentation.Standard));
                map.MapMember(x => x.TopicId).SetSerializer(new GuidSerializer(GuidRepresentation.Standard));
                map.MapMember(x => x.LeaseToken).SetSerializer(new NullableSerializer<Guid>(new GuidSerializer(GuidRepresentation.Standard)));
                map.MapMember(x => x.Status).SetSerializer(new EnumSerializer<OutboxStatus>(BsonType.Int32));
                map.MapMember(x => x.DestinationKind).SetSerializer(new EnumSerializer<OutboxDestinationKind>(BsonType.Int32));
            });
        }
    }
}
