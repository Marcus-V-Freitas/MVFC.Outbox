using Microsoft.EntityFrameworkCore;
using MVFC.Outbox.EntityFrameworkCore.Extensions;

namespace MVFC.Outbox.Tests.Integration;

public sealed class ConvertedRelationalOutboxContext(DbContextOptions<ConvertedRelationalOutboxContext> options) : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        var messages = modelBuilder.AddOutbox();

        messages.ToTable("outbox");
        messages.Property(x => x.AggregateType).HasConversion(value => "custom/" + value, value => value.Substring(7));
    }
}
