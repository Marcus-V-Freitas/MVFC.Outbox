using Microsoft.EntityFrameworkCore;
using MongoDB.EntityFrameworkCore.Extensions;
using MVFC.Outbox.EntityFrameworkCore.Extensions;
using MVFC.Outbox.MongoDB.EntityFrameworkCore.Extensions;

namespace MVFC.Outbox.Tests.Integration;

public sealed class TestApplicationDbContext(DbContextOptions<TestApplicationDbContext> options) : DbContext(options)
{
    public DbSet<BusinessRecord> Orders => Set<BusinessRecord>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        var orders = modelBuilder.Entity<BusinessRecord>();

        orders.HasKey(x => x.Id);
        orders.Property(x => x.Id).HasMaxLength(128);

        if (Database.ProviderName == "MongoDB.EntityFrameworkCore")
        {
            modelBuilder.AddOutboxCollection();
            orders.ToCollection("orders");
        }
        else
        {
            modelBuilder.AddOutboxTable();
            orders.ToTable("orders");
        }
    }
}
