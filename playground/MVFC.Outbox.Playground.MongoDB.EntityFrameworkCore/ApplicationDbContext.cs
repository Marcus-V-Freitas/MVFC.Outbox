using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.EntityFrameworkCore.Extensions;
using MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore.Models;
using Microsoft.EntityFrameworkCore;
using MongoDB.EntityFrameworkCore.Extensions;

namespace MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore;

public sealed class ApplicationDbContext(DbContextOptions<ApplicationDbContext> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();

    public DbSet<Customer> Customers => Set<Customer>();

    public DbSet<HandledMessage> HandledMessages => Set<HandledMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Order>().HasKey(order => order.Id);
        modelBuilder.Entity<Customer>().HasKey(customer => customer.Id);
        modelBuilder.Entity<HandledMessage>().HasKey(message => message.Id);
        modelBuilder.Entity<Order>().ToCollection("orders");
        modelBuilder.Entity<Customer>().ToCollection("customers");
        modelBuilder.Entity<HandledMessage>().ToCollection("handled_messages");
        modelBuilder.AddOutbox().ToCollection("outbox");
    }
}
