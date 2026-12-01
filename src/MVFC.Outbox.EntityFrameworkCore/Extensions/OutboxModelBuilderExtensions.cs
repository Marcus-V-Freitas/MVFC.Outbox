using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using MVFC.Outbox.EntityFrameworkCore.Mappings;
using MVFC.Outbox.Messages;

namespace MVFC.Outbox.EntityFrameworkCore.Extensions;

public static class OutboxModelBuilderExtensions
{
    public static EntityTypeBuilder<OutboxMessage> AddOutbox(this ModelBuilder modelBuilder)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);

        var entity = modelBuilder.Entity<OutboxMessage>();

        new OutboxMessageConfiguration().Configure(entity);

        return entity;
    }
}
