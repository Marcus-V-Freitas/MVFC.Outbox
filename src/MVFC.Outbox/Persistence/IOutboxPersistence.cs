using MVFC.Outbox.Messages;
using MVFC.Outbox.Publishing;

namespace MVFC.Outbox.Persistence;

/// <summary>Saves and reads outbox messages in the configured database. Dispatch additionally requires IOutboxExecutionPersistence.</summary>
public interface IOutboxPersistence
{
    /// <summary>Stages messages in the caller's transaction, or persists them when the provider owns the write.</summary>
    ValueTask<OutboxWriteState> StageAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken cancellationToken);

    /// <summary>Atomically reserves eligible messages, up to count, using a new lease token for each acquisition.</summary>
    ValueTask<IReadOnlyList<OutboxMessage>> ClaimAsync(DateTime nowUtc, TimeSpan leaseDuration, int count, bool retriesFirst, CancellationToken cancellationToken);

    /// <summary>Marks a message as processed only when its current lease token matches and has not expired.</summary>
    ValueTask<bool> CompleteAsync(Guid id, Guid leaseToken, DateTime nowUtc, DateTime expiresAtUtc, CancellationToken cancellationToken);

    /// <summary>Records a failure and its retry or terminal state only when the current unexpired lease matches.</summary>
    ValueTask<bool> FailAsync(Guid id, Guid leaseToken, DateTime nowUtc, DateTime nextAttemptAtUtc, string errorCode, bool terminal, CancellationToken cancellationToken);

    /// <summary>Requeues an error without an active lease, resetting failure attempts and terminal state.</summary>
    ValueTask<bool> RequeueAsync(Guid id, DateTime nowUtc, CancellationToken cancellationToken);

    /// <summary>Reads a bounded set of error messages for backoffice inspection.</summary>
    ValueTask<IReadOnlyList<OutboxMessage>> GetErrorsAsync(int count, CancellationToken cancellationToken);

    /// <summary>Deletes only successfully processed messages whose retention has expired, up to count.</summary>
    ValueTask<int> DeleteExpiredAsync(DateTime nowUtc, int count, CancellationToken cancellationToken);
}
