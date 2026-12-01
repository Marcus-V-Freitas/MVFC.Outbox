using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;

namespace MVFC.Outbox.Processing;

public sealed class OutboxAdministration(IOutboxPersistence persistence, TimeProvider clock)
{
    public ValueTask<bool> RequeueAsync(Guid id, CancellationToken cancellationToken = default) =>
        persistence.RequeueAsync(id, clock.GetUtcNow().UtcDateTime, cancellationToken);

    public ValueTask<IReadOnlyList<OutboxMessage>> GetErrorsAsync(int count = 100, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(count);

        return persistence.GetErrorsAsync(count, cancellationToken);
    }
}
