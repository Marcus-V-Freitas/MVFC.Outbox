using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using MongoDB.EntityFrameworkCore.Extensions;
using MVFC.Outbox.EntityFrameworkCore.Extensions;
using MVFC.Outbox.Messages;

namespace MVFC.Outbox.MongoDB.EntityFrameworkCore.Extensions;

public static class MongoOutboxModelBuilderExtensions
{
    /// <summary>Maps Outbox properties and indexes to a MongoDB collection, using outbox by default.</summary>
    public static EntityTypeBuilder<OutboxMessage> AddOutboxCollection(this ModelBuilder modelBuilder, string name = "outbox") =>
        modelBuilder.AddOutbox().ToCollection(name);
}
