using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using MVFC.Outbox.EntityFrameworkCore.Mappings;
using MVFC.Outbox.Messages;

namespace MVFC.Outbox.EntityFrameworkCore.Extensions;

public static class OutboxModelBuilderExtensions
{
    /// <summary>Maps Outbox properties and indexes to a relational table, using outbox by default.</summary>
    public static EntityTypeBuilder<OutboxMessage> AddOutboxTable(this ModelBuilder modelBuilder, string name = "outbox", string? schema = null) =>
        modelBuilder.AddOutbox().ToTable(name, schema);

    /// <summary>Configures shared Outbox properties and indexes without choosing a table or collection.</summary>
    public static EntityTypeBuilder<OutboxMessage> AddOutbox(this ModelBuilder modelBuilder)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);

        var entity = modelBuilder.Entity<OutboxMessage>();

        new OutboxMessageConfiguration().Configure(entity);

        return entity;
    }
}
