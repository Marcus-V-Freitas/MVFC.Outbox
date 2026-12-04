using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using MongoDB.Bson.Serialization.Serializers;
using MVFC.Outbox.Messages;

namespace MVFC.Outbox.MongoDB.Mappings;

internal static class OutboxMessageBsonMapping
{
    internal static void Configure(BsonClassMap<OutboxMessage> map)
    {
        map.AutoMap();
        map.MapIdMember(x => x.Id).SetSerializer(new GuidSerializer(GuidRepresentation.Standard));
        map.MapMember(x => x.EventType).SetSerializer(new GuidSerializer(GuidRepresentation.Standard));
        map.MapMember(x => x.LeaseToken).SetSerializer(new NullableSerializer<Guid>(new GuidSerializer(GuidRepresentation.Standard)));
        map.MapMember(x => x.Status).SetSerializer(new EnumSerializer<OutboxStatus>(BsonType.Int32));
        map.MapMember(x => x.DestinationKind).SetSerializer(new EnumSerializer<OutboxDestinationKind>(BsonType.Int32));
    }
}
