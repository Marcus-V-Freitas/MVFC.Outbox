using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;

namespace MVFC.Outbox.Processing;

public sealed class OutboxAdministration(IOutboxStore store, TimeProvider clock)
{
    public ValueTask<bool> RequeueAsync(Guid id, CancellationToken cancellationToken = default) =>
        store.RequeueAsync(id, clock.GetUtcNow().UtcDateTime, cancellationToken);

    public ValueTask<IReadOnlyList<OutboxMessage>> GetErrorsAsync(int count = 100, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(count);

        return store.GetErrorsAsync(count, cancellationToken);
    }
}
