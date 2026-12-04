using Microsoft.EntityFrameworkCore;
using MVFC.Outbox.MongoDB.EntityFrameworkCore.Extensions;
using MVFC.Outbox.Messages;

namespace MVFC.Outbox.MongoDB.EntityFrameworkCore;

public sealed class MongoOutboxDbContext(DbContextOptions<MongoOutboxDbContext> options, MongoOutboxOptions mongoOptions)
    : DbContext(options)
{
    private readonly MongoOutboxOptions _mongoOptions = mongoOptions;

    public DbSet<OutboxMessage> Messages => Set<OutboxMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.AddOutboxCollection(_mongoOptions.CollectionName);
    }
}
