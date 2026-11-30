using MVFC.Outbox.Messages;
using MVFC.Outbox.Publishing;

namespace MVFC.Outbox.Persistence;

/// <summary>Provider operations. Every state change must check the current lease token.</summary>
public interface IOutboxStore
{
    ValueTask<OutboxWriteState> StageAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken cancellationToken);

    ValueTask<IReadOnlyList<OutboxMessage>> ClaimAsync(DateTime nowUtc, TimeSpan leaseDuration, int count, bool retriesFirst, CancellationToken cancellationToken);

    ValueTask<bool> CompleteAsync(Guid id, Guid leaseToken, DateTime nowUtc, DateTime expiresAtUtc, CancellationToken cancellationToken);

    ValueTask<bool> FailAsync(Guid id, Guid leaseToken, DateTime nowUtc, DateTime nextAttemptAtUtc, string errorCode, bool terminal, CancellationToken cancellationToken);

    ValueTask<bool> RequeueAsync(Guid id, DateTime nowUtc, CancellationToken cancellationToken);

    ValueTask<IReadOnlyList<OutboxMessage>> GetErrorsAsync(int count, CancellationToken cancellationToken);

    ValueTask<int> DeleteExpiredAsync(DateTime nowUtc, int count, CancellationToken cancellationToken);
}
