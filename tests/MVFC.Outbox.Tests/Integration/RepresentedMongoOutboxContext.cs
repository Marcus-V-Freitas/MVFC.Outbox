using Microsoft.EntityFrameworkCore;
using MongoDB.Bson;
using MongoDB.EntityFrameworkCore.Extensions;
using MVFC.Outbox.EntityFrameworkCore.Extensions;

namespace MVFC.Outbox.Tests.Integration;

public sealed class RepresentedMongoOutboxContext(DbContextOptions<RepresentedMongoOutboxContext> options) : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        var messages = modelBuilder.AddOutbox();

        messages.ToCollection("custom_outbox");
        messages.Property(x => x.Priority).HasBsonRepresentation(BsonType.String);
    }
}
