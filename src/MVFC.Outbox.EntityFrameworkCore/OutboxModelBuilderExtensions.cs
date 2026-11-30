using MVFC.Outbox.Messages;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;

namespace MVFC.Outbox.EntityFrameworkCore;

public static class OutboxModelBuilderExtensions
{
    public static EntityTypeBuilder<OutboxMessage> AddOutbox(this ModelBuilder modelBuilder)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);

        var entity = modelBuilder.Entity<OutboxMessage>();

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
        entity.HasIndex(x => new { x.Status, x.IsTerminal, x.NextAttemptAtUtc, x.Priority, x.QueuedAtUtc })
              .HasDatabaseName("ix_outbox_dispatch");
        entity.HasIndex(x => new { x.AggregateType, x.AggregateId }).HasDatabaseName("ix_outbox_aggregate");
        entity.HasIndex(x => x.LeaseUntilUtc).HasDatabaseName("ix_outbox_lease");
        entity.HasIndex(x => x.ExpiresAtUtc).HasDatabaseName("ix_outbox_expiration");

        return entity;
    }
}
