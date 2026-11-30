using MVFC.Outbox.Messages;

namespace MVFC.Outbox.Persistence;

/// <summary>Optional execution capabilities. Each call must use an independent scope; renewal must atomically reject expired or replaced acquisitions.</summary>
public interface IOutboxExecutionStore
{
    /// <summary>True only when the provider permits bounded repeated cleanup batches. Defaults to false for custom stores.</summary>
    bool SupportsCleanupBatching => false;

    /// <summary>Extends an unexpired acquisition without changing its identity or attempt count. False means ownership was not established.</summary>
    ValueTask<bool> RenewAsync(Guid id, Guid leaseToken, DateTime nowUtc, TimeSpan leaseDuration, CancellationToken cancellationToken);

    /// <summary>Reads durable state without tracking, to reconcile a lost persistence response. Does not execute or acquire a message.</summary>
    ValueTask<OutboxMessage?> ReadExecutionAsync(Guid id, CancellationToken cancellationToken);
}
