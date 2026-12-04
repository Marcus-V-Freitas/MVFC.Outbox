using Microsoft.EntityFrameworkCore;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Publishing;

namespace MVFC.Outbox.EntityFrameworkCore;

/// <summary>Stages messages in the application context and updates worker state without tracking entities.</summary>
public abstract class RelationalOutboxPersistence<TContext>(TContext context) : IOutboxExecutionPersistence, IOutboxBacklogReader
    where TContext : DbContext
{
    private readonly EntityFrameworkOutboxPersistence<TContext> _persistence = new EntityFrameworkOutboxPersistence<TContext>(context);

    protected TContext Context { get; } = context;

    public bool SupportsCleanupBatching => true;

    public ValueTask<OutboxWriteState> StageAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken cancellationToken) =>
        _persistence.StageAsync(messages, cancellationToken);

    public virtual ValueTask<IReadOnlyList<OutboxMessage>> ClaimAsync(
        DateTime nowUtc, TimeSpan leaseDuration, int count, bool retriesFirst, CancellationToken cancellationToken) =>
        _persistence.ClaimAsync(nowUtc, leaseDuration, count, retriesFirst, cancellationToken);

    public ValueTask<OutboxMessage?> ReadExecutionAsync(Guid id, CancellationToken cancellationToken) =>
        _persistence.ReadExecutionAsync(id, cancellationToken);

    public async ValueTask<bool> RenewAsync(Guid id, Guid leaseToken, DateTime nowUtc, TimeSpan leaseDuration, CancellationToken cancellationToken) =>
        await Reserved(id, leaseToken, nowUtc).ExecuteUpdateAsync(setters => setters
            .SetProperty(x => x.LeaseUntilUtc, nowUtc + leaseDuration)
            .SetProperty(x => x.Version, x => x.Version + 1), cancellationToken).ConfigureAwait(false) == 1;

    public async ValueTask<bool> CompleteAsync(Guid id, Guid leaseToken, DateTime nowUtc, DateTime expiresAtUtc, CancellationToken cancellationToken) =>
        await Reserved(id, leaseToken, nowUtc).ExecuteUpdateAsync(setters => setters
            .SetProperty(x => x.Status, OutboxStatus.Processed)
            .SetProperty(x => x.ProcessedAtUtc, nowUtc)
            .SetProperty(x => x.ExpiresAtUtc, expiresAtUtc)
            .SetProperty(x => x.Error, (string?)null)
            .SetProperty(x => x.LeaseToken, (Guid?)null)
            .SetProperty(x => x.LeaseUntilUtc, (DateTime?)null)
            .SetProperty(x => x.Version, x => x.Version + 1), cancellationToken).ConfigureAwait(false) == 1;

    public async ValueTask<bool> FailAsync(Guid id, Guid leaseToken, DateTime nowUtc, DateTime nextAttemptAtUtc, string errorCode, bool terminal, CancellationToken cancellationToken) =>
        await Reserved(id, leaseToken, nowUtc).ExecuteUpdateAsync(setters => setters
            .SetProperty(x => x.Status, OutboxStatus.Error)
            .SetProperty(x => x.RetryCount, x => x.RetryCount + 1)
            .SetProperty(x => x.NextAttemptAtUtc, nextAttemptAtUtc)
            .SetProperty(x => x.QueuedAtUtc, nowUtc)
            .SetProperty(x => x.Error, errorCode)
            .SetProperty(x => x.IsTerminal, terminal)
            .SetProperty(x => x.LeaseToken, (Guid?)null)
            .SetProperty(x => x.LeaseUntilUtc, (DateTime?)null)
            .SetProperty(x => x.Version, x => x.Version + 1), cancellationToken).ConfigureAwait(false) == 1;

    public async ValueTask<bool> RequeueAsync(Guid id, DateTime nowUtc, CancellationToken cancellationToken) =>
        await Context.Set<OutboxMessage>()
            .Where(x => x.Id == id && x.Status == OutboxStatus.Error && (x.LeaseUntilUtc == null || x.LeaseUntilUtc <= nowUtc))
            .ExecuteUpdateAsync(setters => setters
                .SetProperty(x => x.Status, OutboxStatus.Pending)
                .SetProperty(x => x.ClaimedAtUtc, (DateTime?)null)
                .SetProperty(x => x.RetryCount, 0)
                .SetProperty(x => x.IsTerminal, false)
                .SetProperty(x => x.NextAttemptAtUtc, nowUtc)
                .SetProperty(x => x.QueuedAtUtc, nowUtc)
                .SetProperty(x => x.Error, (string?)null)
                .SetProperty(x => x.LeaseToken, (Guid?)null)
                .SetProperty(x => x.LeaseUntilUtc, (DateTime?)null)
                .SetProperty(x => x.Version, x => x.Version + 1), cancellationToken).ConfigureAwait(false) == 1;

    public ValueTask<IReadOnlyList<OutboxMessage>> GetErrorsAsync(int count, CancellationToken cancellationToken) =>
        _persistence.GetErrorsAsync(count, cancellationToken);

    public ValueTask<OutboxBacklogSnapshot> ReadBacklogAsync(DateTime nowUtc, CancellationToken cancellationToken) =>
        _persistence.ReadBacklogAsync(nowUtc, cancellationToken);

    public async ValueTask<int> DeleteExpiredAsync(DateTime nowUtc, int count, CancellationToken cancellationToken)
    {
        var expired = await Context.Set<OutboxMessage>().Where(x => x.Status == OutboxStatus.Processed && x.ExpiresAtUtc <= nowUtc)
            .OrderBy(x => x.ExpiresAtUtc).Take(count).Select(x => x.Id).ToListAsync(cancellationToken).ConfigureAwait(false);

        return await Context.Set<OutboxMessage>()
            .Where(x => expired.Contains(x.Id) && x.Status == OutboxStatus.Processed && x.ExpiresAtUtc <= nowUtc)
            .ExecuteDeleteAsync(cancellationToken).ConfigureAwait(false);
    }

    private IQueryable<OutboxMessage> Reserved(Guid id, Guid token, DateTime nowUtc) =>
        Context.Set<OutboxMessage>().Where(x => x.Id == id && x.LeaseToken == token &&
            x.LeaseUntilUtc > nowUtc && x.Status != OutboxStatus.Processed);
}
