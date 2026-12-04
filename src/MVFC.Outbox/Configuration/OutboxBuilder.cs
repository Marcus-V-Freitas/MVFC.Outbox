using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.Aggregates;
using MVFC.Outbox.Handlers;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;

namespace MVFC.Outbox.Configuration;

public sealed class OutboxBuilder(IServiceCollection services, OutboxOptions options, AggregateRegistry aggregates)
{
    private readonly AggregateRegistry _aggregates = aggregates;

    public IServiceCollection Services { get; } = services;

    public OutboxOptions Options { get; } = options;

    /// <summary>Whether a database persistence provider has already been registered.</summary>
    public bool HasPersistence { get; private set; }

    internal bool SupportsExecution { get; private set; }

    internal Dictionary<string, Func<IServiceProvider, OutboxMessage, CancellationToken, ValueTask>> Handlers { get; } =
        [with(StringComparer.Ordinal)];

    public OutboxBuilder Handle<TMessage, THandler>()
        where THandler : class, IOutboxHandler<TMessage>
    {
        var alias = _aggregates.Get(typeof(TMessage)).AggregateType;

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
        _aggregates.Map(aggregateId, aggregateType);

        return this;
    }

    /// <summary>Registers one scoped persistence provider. ConsumerProducer also requires IOutboxExecutionPersistence.</summary>
    public OutboxBuilder UsePersistence<TPersistence>() where TPersistence : class, IOutboxPersistence
    {
        if (HasPersistence)
        {
            throw new InvalidOperationException("Choose exactly one Outbox persistence provider per service collection.");
        }

        Services.AddScoped<IOutboxPersistence, TPersistence>();

        HasPersistence = true;
        SupportsExecution = typeof(IOutboxExecutionPersistence).IsAssignableFrom(typeof(TPersistence));

        return this;
    }
}
