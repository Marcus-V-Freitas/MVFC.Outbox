using MVFC.Outbox.EntityFrameworkCore.Extensions;
using MVFC.Outbox.Messages;
using Microsoft.EntityFrameworkCore;

namespace MVFC.Outbox.EntityFrameworkCore;

public sealed class OutboxDbContext(DbContextOptions<OutboxDbContext> options) : DbContext(options)
{
    public DbSet<OutboxMessage> Messages => Set<OutboxMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder) =>
        modelBuilder.AddOutbox().ToTable("outbox");
}
