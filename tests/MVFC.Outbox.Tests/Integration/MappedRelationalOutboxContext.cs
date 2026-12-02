using Microsoft.EntityFrameworkCore;
using MVFC.Outbox.EntityFrameworkCore.Extensions;

namespace MVFC.Outbox.Tests.Integration;

public sealed class MappedRelationalOutboxContext(DbContextOptions<MappedRelationalOutboxContext> options) : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        var messages = modelBuilder.AddOutbox();

        messages.ToTable("custom_outbox", Database.ProviderName == "Npgsql.EntityFrameworkCore.PostgreSQL" ? "custom" : null);
        messages.Property(x => x.Id).HasColumnName("message_id");
        messages.Property(x => x.Status).HasColumnName("message_status");
        messages.Property(x => x.Priority).HasColumnName("message_priority");
        messages.Property(x => x.QueuedAtUtc).HasColumnName("queued_at");
        messages.Property(x => x.NextAttemptAtUtc).HasColumnName("next_attempt");
        messages.Property(x => x.LeaseToken).HasColumnName("lease_token");
        messages.Property(x => x.LeaseUntilUtc).HasColumnName("lease_until");
        messages.Property(x => x.Version).HasColumnName("version");
    }
}
