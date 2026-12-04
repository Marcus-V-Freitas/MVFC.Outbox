using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;

namespace MVFC.Outbox.Processing;

public sealed class OutboxAdministration(IOutboxPersistence persistence, TimeProvider clock)
{
    private readonly IOutboxPersistence _persistence = persistence;

    private readonly TimeProvider _clock = clock;

    public ValueTask<bool> RequeueAsync(Guid id, CancellationToken cancellationToken = default) =>
        _persistence.RequeueAsync(id, _clock.GetUtcNow().UtcDateTime, cancellationToken);

    public ValueTask<IReadOnlyList<OutboxMessage>> GetErrorsAsync(int count = 100, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(count);

        return _persistence.GetErrorsAsync(count, cancellationToken);
    }
}
