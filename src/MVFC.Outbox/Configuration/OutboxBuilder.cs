using MVFC.Outbox.Aggregates;
using MVFC.Outbox.Handlers;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using Microsoft.Extensions.DependencyInjection;

namespace MVFC.Outbox.Configuration;

public sealed class OutboxBuilder(IServiceCollection services, OutboxOptions options, AggregateRegistry aggregates)
{
    public IServiceCollection Services { get; } = services;

    public OutboxOptions Options { get; } = options;

    public bool HasStore { get; private set; }

    internal Dictionary<string, Func<IServiceProvider, OutboxMessage, CancellationToken, ValueTask>> Handlers { get; } =
        [with(StringComparer.Ordinal)];

    public OutboxBuilder Handle<TMessage, THandler>()
        where THandler : class, IOutboxHandler<TMessage>
    {
        var alias = aggregates.Get(typeof(TMessage)).AggregateType;

        if (!Handlers.TryAdd(alias, OutboxHandlerInvoker.InvokeAsync<TMessage, THandler>))
        {
            throw new InvalidOperationException($"An Outbox handler already exists for {alias}.");
        }

        Services.AddScoped<THandler>();

        return this;
    }

    public OutboxBuilder ProducerOnly()
    {
        Options.Mode = OutboxMode.ProducerOnly;

        return this;
    }

    public OutboxBuilder ConsumerProducer()
    {
        Options.Mode = OutboxMode.ConsumerProducer;

        return this;
    }

    public OutboxBuilder MapAggregate<T, TId>(Func<T, TId> aggregateId, string aggregateType)
    {
        aggregates.Map(aggregateId, aggregateType);

        return this;
    }

    public OutboxBuilder UseStore<TStore>() where TStore : class, IOutboxStore
    {
        if (HasStore)
        {
            throw new InvalidOperationException("Choose exactly one Outbox store per service collection.");
        }

        Services.AddScoped<IOutboxStore, TStore>();

        HasStore = true;

        return this;
    }
}
