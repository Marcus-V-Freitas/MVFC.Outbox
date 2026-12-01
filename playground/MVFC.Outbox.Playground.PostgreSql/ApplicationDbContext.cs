using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.EntityFrameworkCore.Extensions;
using MVFC.Outbox.Playground.PostgreSql.Models;
using Microsoft.EntityFrameworkCore;

namespace MVFC.Outbox.Playground.PostgreSql;

/// <summary>Application database context sharing the same transaction between business entities and the Outbox.</summary>
public sealed class ApplicationDbContext(DbContextOptions<ApplicationDbContext> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();

    public DbSet<Customer> Customers => Set<Customer>();

    public DbSet<HandledMessage> HandledMessages => Set<HandledMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);

        modelBuilder.Entity<Order>().HasKey(order => order.Id);
        modelBuilder.Entity<Customer>().HasKey(customer => customer.Id);
        modelBuilder.Entity<HandledMessage>().HasKey(message => message.Id);
        modelBuilder.AddOutbox().ToTable("outbox");
    }
}
