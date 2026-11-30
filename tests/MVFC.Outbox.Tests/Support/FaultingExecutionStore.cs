using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Publishing;

namespace MVFC.Outbox.Tests.Support;

public sealed class FaultingExecutionStore(IOutboxStore store, ExecutionProbe probe) : IOutboxStore, IOutboxExecutionStore
{
    public bool SupportsCleanupBatching => store is IOutboxExecutionStore { SupportsCleanupBatching: true };
    public ValueTask<OutboxWriteState> StageAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken cancellationToken) => store.StageAsync(messages, cancellationToken);
    public ValueTask<IReadOnlyList<OutboxMessage>> ClaimAsync(DateTime nowUtc, TimeSpan leaseDuration, int count, bool retriesFirst, CancellationToken cancellationToken) =>
        InvokeAsync("claim", Guid.Empty, () => store.ClaimAsync(nowUtc, leaseDuration, count, retriesFirst, cancellationToken), cancellationToken);
    public ValueTask<bool> RenewAsync(Guid id, Guid leaseToken, DateTime nowUtc, TimeSpan leaseDuration, CancellationToken cancellationToken) =>
        InvokeAsync("renew", id, () => ((IOutboxExecutionStore)store).RenewAsync(id, leaseToken, nowUtc, leaseDuration, cancellationToken), cancellationToken);
    public ValueTask<OutboxMessage?> ReadExecutionAsync(Guid id, CancellationToken cancellationToken) =>
        InvokeAsync("read", id, () => ((IOutboxExecutionStore)store).ReadExecutionAsync(id, cancellationToken), cancellationToken);
    public ValueTask<bool> CompleteAsync(Guid id, Guid leaseToken, DateTime nowUtc, DateTime expiresAtUtc, CancellationToken cancellationToken) =>
        InvokeAsync("complete", id, () => store.CompleteAsync(id, leaseToken, nowUtc, expiresAtUtc, cancellationToken), cancellationToken);
    public ValueTask<bool> FailAsync(Guid id, Guid leaseToken, DateTime nowUtc, DateTime nextAttemptAtUtc, string errorCode, bool terminal, CancellationToken cancellationToken) =>
        InvokeAsync("fail", id, () => store.FailAsync(id, leaseToken, nowUtc, nextAttemptAtUtc, errorCode, terminal, cancellationToken), cancellationToken);
    public ValueTask<bool> RequeueAsync(Guid id, DateTime nowUtc, CancellationToken cancellationToken) => store.RequeueAsync(id, nowUtc, cancellationToken);
    public ValueTask<IReadOnlyList<OutboxMessage>> GetErrorsAsync(int count, CancellationToken cancellationToken) => store.GetErrorsAsync(count, cancellationToken);
    public ValueTask<int> DeleteExpiredAsync(DateTime nowUtc, int count, CancellationToken cancellationToken) =>
        InvokeAsync("cleanup", Guid.Empty, () => store.DeleteExpiredAsync(nowUtc, count, cancellationToken), cancellationToken);

    private async ValueTask<T> InvokeAsync<T>(string operation, Guid id, Func<ValueTask<T>> action, CancellationToken cancellationToken)
    {
        probe.Calls.Enqueue(operation);

        if (probe.Before is { } before)
            await before(operation, id, cancellationToken);

        var result = await action();

        if (probe.After is { } after)
            await after(operation, id, cancellationToken);

        return result;
    }
}
