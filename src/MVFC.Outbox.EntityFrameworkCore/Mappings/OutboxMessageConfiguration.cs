using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using MVFC.Outbox.Messages;

namespace MVFC.Outbox.EntityFrameworkCore.Mappings;

internal sealed class OutboxMessageConfiguration : IEntityTypeConfiguration<OutboxMessage>
{
    public void Configure(EntityTypeBuilder<OutboxMessage> entity)
    {
        ConfigureProperties(entity);
        ConfigureIndexes(entity);
    }

    private static void ConfigureProperties(EntityTypeBuilder<OutboxMessage> entity)
    {
        entity.HasKey(x => x.Id);
        entity.Property(x => x.Id).ValueGeneratedNever();
        entity.Property(x => x.Status).HasConversion<int>();
        entity.Property(x => x.DestinationKind).HasConversion<int>();
        entity.Property(x => x.Version).IsConcurrencyToken();
        entity.Property(x => x.AggregateId).HasMaxLength(256);
        entity.Property(x => x.AggregateType).HasMaxLength(128);
        entity.Property(x => x.ProjectId).HasMaxLength(256);
        entity.Property(x => x.MessageType).HasMaxLength(128);
        entity.Property(x => x.LastErrorCode).HasMaxLength(128);
    }

    private static void ConfigureIndexes(EntityTypeBuilder<OutboxMessage> entity)
    {
        entity.HasIndex(x => new { x.Status, x.IsTerminal, x.NextAttemptAtUtc, x.Priority, x.QueuedAtUtc })
              .HasDatabaseName("ix_outbox_dispatch");
        entity.HasIndex(x => new { x.IsTerminal, x.Status, x.Priority, x.QueuedAtUtc, x.Id }, "ix_outbox_ready")
              .IsDescending(false, false, true, false, false);
        entity.HasIndex(x => new { x.IsTerminal, x.Status, x.Priority, x.QueuedAtUtc, x.Id }, "ix_outbox_retry")
              .IsDescending(false, true, true, false, false);
        entity.HasIndex(x => new { x.AggregateType, x.AggregateId }).HasDatabaseName("ix_outbox_aggregate");
        entity.HasIndex(x => x.LeaseUntilUtc).HasDatabaseName("ix_outbox_lease");
        entity.HasIndex(x => x.ExpiresAtUtc).HasDatabaseName("ix_outbox_expiration");
    }
}
