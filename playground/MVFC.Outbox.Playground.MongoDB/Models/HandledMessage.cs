using MongoDB.Bson;
using MongoDB.Bson.Serialization.Attributes;

namespace MVFC.Outbox.Playground.MongoDB.Models;

public sealed class HandledMessage
{
    [BsonGuidRepresentation(GuidRepresentation.Standard)]
    public Guid Id { get; set; }
}
