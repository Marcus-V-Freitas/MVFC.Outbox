using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Publishing;

namespace MVFC.Outbox.Tests.Support;

public sealed class FaultingExecutionPersistence(IOutboxPersistence persistence, ExecutionProbe probe) : IOutboxExecutionPersistence
{
    private readonly IOutboxPersistence _persistence = persistence;

    private readonly ExecutionProbe _probe = probe;

    public bool SupportsCleanupBatching => _persistence is IOutboxExecutionPersistence { SupportsCleanupBatching: true };

    public ValueTask<OutboxWriteState> StageAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken cancellationToken) => _persistence.StageAsync(messages, cancellationToken);

    public ValueTask<IReadOnlyList<OutboxMessage>> ClaimAsync(DateTime nowUtc, TimeSpan leaseDuration, int count, bool retriesFirst, CancellationToken cancellationToken) =>
        InvokeAsync("claim", Guid.Empty, () => _persistence.ClaimAsync(nowUtc, leaseDuration, count, retriesFirst, cancellationToken), cancellationToken);

    public ValueTask<bool> RenewAsync(Guid id, Guid leaseToken, DateTime nowUtc, TimeSpan leaseDuration, CancellationToken cancellationToken) =>
        InvokeAsync("renew", id, () => ((IOutboxExecutionPersistence)_persistence).RenewAsync(id, leaseToken, nowUtc, leaseDuration, cancellationToken), cancellationToken);

    public ValueTask<OutboxMessage?> ReadExecutionAsync(Guid id, CancellationToken cancellationToken) =>
        InvokeAsync("read", id, () => ((IOutboxExecutionPersistence)_persistence).ReadExecutionAsync(id, cancellationToken), cancellationToken);

    public ValueTask<bool> CompleteAsync(Guid id, Guid leaseToken, DateTime nowUtc, DateTime expiresAtUtc, CancellationToken cancellationToken) =>
        InvokeAsync("complete", id, () => _persistence.CompleteAsync(id, leaseToken, nowUtc, expiresAtUtc, cancellationToken), cancellationToken);

    public ValueTask<bool> FailAsync(Guid id, Guid leaseToken, DateTime nowUtc, DateTime nextAttemptAtUtc, string errorCode, bool terminal, CancellationToken cancellationToken) =>
        InvokeAsync("fail", id, () => _persistence.FailAsync(id, leaseToken, nowUtc, nextAttemptAtUtc, errorCode, terminal, cancellationToken), cancellationToken);

    public ValueTask<bool> RequeueAsync(Guid id, DateTime nowUtc, CancellationToken cancellationToken) => _persistence.RequeueAsync(id, nowUtc, cancellationToken);

    public ValueTask<IReadOnlyList<OutboxMessage>> GetErrorsAsync(int count, CancellationToken cancellationToken) => _persistence.GetErrorsAsync(count, cancellationToken);

    public ValueTask<int> DeleteExpiredAsync(DateTime nowUtc, int count, CancellationToken cancellationToken) =>
        InvokeAsync("cleanup", Guid.Empty, () => _persistence.DeleteExpiredAsync(nowUtc, count, cancellationToken), cancellationToken);

    private async ValueTask<T> InvokeAsync<T>(string operation, Guid id, Func<ValueTask<T>> action, CancellationToken cancellationToken)
    {
        _probe.Calls.Enqueue(operation);

        if (_probe.Before is { } before)
            await before(operation, id, cancellationToken);

        var result = await action();

        if (_probe.After is { } after)
            await after(operation, id, cancellationToken);

        return result;
    }
}
