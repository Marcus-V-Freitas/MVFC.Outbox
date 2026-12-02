using Microsoft.EntityFrameworkCore;
using MongoDB.EntityFrameworkCore.Extensions;
using MVFC.Outbox.EntityFrameworkCore.Extensions;

namespace MVFC.Outbox.Tests.Integration;

public sealed class ConvertedMongoOutboxContext(DbContextOptions<ConvertedMongoOutboxContext> options) : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        var messages = modelBuilder.AddOutbox();

        messages.ToCollection("custom_outbox");
        messages.Property(x => x.AggregateType).HasConversion(value => "custom/" + value, value => value.Substring(7));
    }
}
