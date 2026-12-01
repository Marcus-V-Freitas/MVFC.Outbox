using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.EntityFrameworkCore.Extensions;
using Microsoft.EntityFrameworkCore;
using MongoDB.EntityFrameworkCore.Extensions;

namespace MVFC.Outbox.Tests.Integration;

public sealed class TestApplicationDbContext(DbContextOptions<TestApplicationDbContext> options) : DbContext(options)
{
    public DbSet<BusinessRecord> Orders => Set<BusinessRecord>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        var messages = modelBuilder.AddOutbox();
        var orders = modelBuilder.Entity<BusinessRecord>();
        orders.HasKey(x => x.Id);
        orders.Property(x => x.Id).HasMaxLength(128);

        if (Database.ProviderName == "MongoDB.EntityFrameworkCore")
        {
            messages.ToCollection("outbox");
            orders.ToCollection("orders");
        }
        else
        {
            messages.ToTable("outbox");
            orders.ToTable("orders");
        }
    }
}
