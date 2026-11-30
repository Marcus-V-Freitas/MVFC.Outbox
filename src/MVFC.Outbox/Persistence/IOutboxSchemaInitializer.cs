namespace MVFC.Outbox.Persistence;

public interface IOutboxSchemaInitializer
{
    ValueTask InitializeAsync(CancellationToken cancellationToken = default);
}
