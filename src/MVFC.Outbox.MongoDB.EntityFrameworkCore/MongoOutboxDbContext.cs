using MVFC.Outbox.DependencyInjection;
using MVFC.Outbox.Messages;
using Microsoft.EntityFrameworkCore;
using MongoDB.EntityFrameworkCore.Extensions;
using MVFC.Outbox.EntityFrameworkCore;

namespace MVFC.Outbox.MongoDB.EntityFrameworkCore;

public sealed class MongoOutboxDbContext(DbContextOptions<MongoOutboxDbContext> options, MongoOutboxOptions mongoOptions)
    : DbContext(options)
{
    public DbSet<OutboxMessage> Messages => Set<OutboxMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.AddOutbox().ToCollection(mongoOptions.CollectionName);
    }
}
