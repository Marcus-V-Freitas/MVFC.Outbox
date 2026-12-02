using Microsoft.EntityFrameworkCore;
using MongoDB.EntityFrameworkCore.Extensions;
using MVFC.Outbox.EntityFrameworkCore.Extensions;

namespace MVFC.Outbox.Tests.Integration;

public sealed class FilteredOutboxContext(DbContextOptions<FilteredOutboxContext> options) : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        var messages = modelBuilder.AddOutbox();

        messages.HasQueryFilter(x => x.AggregateType == "visible");

        if (Database.ProviderName == "MongoDB.EntityFrameworkCore")
        {
            messages.ToCollection("outbox");
        }
        else
        {
            messages.ToTable("outbox");
        }
    }
}
