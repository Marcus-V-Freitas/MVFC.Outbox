using System.Globalization;

namespace MVFC.Outbox.Aggregates;

public sealed class AggregateRegistry
{
    private readonly Dictionary<Type, AggregateMapping> _mappings = [];

    public void Map<T, TId>(Func<T, TId> selector, string aggregateType)
    {
        ArgumentNullException.ThrowIfNull(selector);
        ArgumentException.ThrowIfNullOrWhiteSpace(aggregateType);

        if (aggregateType.Length > 128)
            throw new ArgumentOutOfRangeException(nameof(aggregateType));

        if (!_mappings.TryAdd(typeof(T), new AggregateMapping(aggregateType, entity =>
            Convert.ToString(selector((T)entity), CultureInfo.InvariantCulture) ?? "")))
        {
            throw new InvalidOperationException($"An aggregate mapping already exists for {typeof(T).Name}.");
        }
    }

    public AggregateMapping Get(Type type)
    {
        ArgumentNullException.ThrowIfNull(type);

        return _mappings.TryGetValue(type, out var mapping)
            ? mapping
            : throw new InvalidOperationException($"Register an aggregate identity for {type.Name} with MapAggregate.");
    }
}
