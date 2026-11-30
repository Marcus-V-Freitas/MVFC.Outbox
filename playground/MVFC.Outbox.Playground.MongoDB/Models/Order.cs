using MongoDB.Bson;
using MongoDB.Bson.Serialization.Attributes;

namespace MVFC.Outbox.Playground.MongoDB.Models;

public sealed class Order
{
    [BsonGuidRepresentation(GuidRepresentation.Standard)]
    public Guid Id { get; set; }

    [BsonGuidRepresentation(GuidRepresentation.Standard)]
    public Guid CustomerId { get; set; }

    public decimal Total { get; set; }

    public bool Processed { get; set; }

    public int ProcessingCount { get; set; }
}
