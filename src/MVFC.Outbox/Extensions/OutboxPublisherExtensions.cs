using MVFC.Outbox.Publishing;

namespace MVFC.Outbox.Extensions;

public static class OutboxPublisherExtensions
{
    public static OutboxMessageBuilder For<T>(this IOutboxPublisher publisher, T entity) where T : notnull
    {
        ArgumentNullException.ThrowIfNull(publisher);
        ArgumentNullException.ThrowIfNull(entity);

        return new OutboxMessageBuilder(publisher, new OutboxEnqueueRequest([entity], []));
    }

    public static OutboxMessageBuilder ForEach<T>(this IOutboxPublisher publisher, IEnumerable<T> entities) where T : notnull
    {
        ArgumentNullException.ThrowIfNull(publisher);
        ArgumentNullException.ThrowIfNull(entities);

        return new OutboxMessageBuilder(publisher, new OutboxEnqueueRequest([.. entities.Cast<object>()], []));
    }
}
