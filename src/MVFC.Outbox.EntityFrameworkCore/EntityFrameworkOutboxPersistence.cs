using Microsoft.EntityFrameworkCore;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Publishing;

namespace MVFC.Outbox.EntityFrameworkCore;

/// <summary>Stages application writes; worker state transitions commit in their own scoped context.</summary>
public sealed class EntityFrameworkOutboxPersistence<TContext>(TContext context) : IOutboxExecutionPersistence, IOutboxBacklogReader where TContext : DbContext
{
    private readonly TContext _context = context;

    public bool SupportsCleanupBatching => _context.Database.ProviderName != "MongoDB.EntityFrameworkCore";

    public async ValueTask<bool> RenewAsync(Guid id, Guid leaseToken, DateTime nowUtc, TimeSpan leaseDuration, CancellationToken cancellationToken)
    {
        var message = await ReservedAsync(id, leaseToken, nowUtc, cancellationToken).ConfigureAwait(false);

        if (message is null)
            return false;

        message.LeaseUntilUtc = nowUtc + leaseDuration;

        return await SaveVersionAsync(message, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<OutboxMessage?> ReadExecutionAsync(Guid id, CancellationToken cancellationToken) =>
        await _context.Set<OutboxMessage>().AsNoTracking().SingleOrDefaultAsync(x => x.Id == id, cancellationToken).ConfigureAwait(false);

    public ValueTask<OutboxWriteState> StageAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        _context.Set<OutboxMessage>().AddRange(messages);

        return ValueTask.FromResult(OutboxWriteState.Staged);
    }

    public async ValueTask<IReadOnlyList<OutboxMessage>> ClaimAsync(DateTime nowUtc, TimeSpan leaseDuration, int count, bool retriesFirst, CancellationToken cancellationToken)
    {
        var eligible = EligibleQuery(_context.Set<OutboxMessage>(), nowUtc);

        var ordered = retriesFirst ? eligible.OrderByDescending(x => x.Status) : eligible.OrderBy(x => x.Status);

        var candidates = await ordered.ThenByDescending(x => x.Priority).ThenBy(x => x.QueuedAtUtc)
                                      .ThenBy(x => x.Id).Take(count).ToListAsync(cancellationToken).ConfigureAwait(false);

        List<OutboxMessage> claimed = [];

        foreach (var message in candidates)
        {
            message.LeaseToken = Guid.NewGuid();
            message.ClaimedAtUtc = nowUtc;
            message.LeaseUntilUtc = nowUtc + leaseDuration;

            if (await SaveVersionAsync(message, cancellationToken).ConfigureAwait(false))
            {
                claimed.Add(message);
            }
        }

        return claimed;
    }

    public async ValueTask<bool> CompleteAsync(Guid id, Guid leaseToken, DateTime nowUtc, DateTime expiresAtUtc, CancellationToken cancellationToken)
    {
        var message = await ReservedAsync(id, leaseToken, nowUtc, cancellationToken).ConfigureAwait(false);

        if (message is null)
            return false;

        message.Status = OutboxStatus.Processed;
        message.ProcessedAtUtc = nowUtc;
        message.ExpiresAtUtc = expiresAtUtc;
        message.Error = null;
        message.LeaseToken = null;
        message.LeaseUntilUtc = null;

        return await SaveVersionAsync(message, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<bool> FailAsync(Guid id, Guid leaseToken, DateTime nowUtc, DateTime nextAttemptAtUtc, string errorCode, bool terminal, CancellationToken cancellationToken)
    {
        var message = await ReservedAsync(id, leaseToken, nowUtc, cancellationToken).ConfigureAwait(false);

        if (message is null)
            return false;

        message.Status = OutboxStatus.Error;

        message.RetryCount++;

        message.NextAttemptAtUtc = nextAttemptAtUtc;
        message.QueuedAtUtc = nowUtc;
        message.Error = errorCode;
        message.IsTerminal = terminal;
        message.LeaseToken = null;
        message.LeaseUntilUtc = null;

        return await SaveVersionAsync(message, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<bool> RequeueAsync(Guid id, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var message = await _context.Set<OutboxMessage>().SingleOrDefaultAsync(x => x.Id == id && x.Status == OutboxStatus.Error && (x.LeaseUntilUtc == null || x.LeaseUntilUtc <= nowUtc), cancellationToken).ConfigureAwait(false);

        if (message is null)
            return false;

        message.Status = OutboxStatus.Pending;
        message.ClaimedAtUtc = null;
        message.RetryCount = 0;
        message.IsTerminal = false;
        message.NextAttemptAtUtc = nowUtc;
        message.QueuedAtUtc = nowUtc;
        message.Error = null;
        message.LeaseToken = null;
        message.LeaseUntilUtc = null;

        return await SaveVersionAsync(message, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<IReadOnlyList<OutboxMessage>> GetErrorsAsync(int count, CancellationToken cancellationToken) =>
        await _context.Set<OutboxMessage>()
                     .AsNoTracking()
                     .Where(x => x.Status == OutboxStatus.Error)
                     .OrderBy(x => x.QueuedAtUtc).ThenBy(x => x.Id).Take(count)
                     .ToListAsync(cancellationToken).ConfigureAwait(false);

    public async ValueTask<OutboxBacklogSnapshot> ReadBacklogAsync(DateTime nowUtc, CancellationToken cancellationToken)
    {
        var query = EligibleQuery(_context.Set<OutboxMessage>().AsNoTracking(), nowUtc);

        var count = await query.LongCountAsync(cancellationToken)
                               .ConfigureAwait(false);

        var oldest = await query.OrderBy(x => x.CreatedAtUtc)
                                .Select(x => (DateTime?)x.CreatedAtUtc)
                                .FirstOrDefaultAsync(cancellationToken)
                                .ConfigureAwait(false);

        return new OutboxBacklogSnapshot(count, oldest);
    }

    public async ValueTask<int> DeleteExpiredAsync(DateTime nowUtc, int count, CancellationToken cancellationToken)
    {
        var expired = await _context.Set<OutboxMessage>().Where(x => x.Status == OutboxStatus.Processed && x.ExpiresAtUtc <= nowUtc)
                                   .OrderBy(x => x.ExpiresAtUtc)
                                   .Take(count)
                                   .ToListAsync(cancellationToken)
                                   .ConfigureAwait(false);

        _context.RemoveRange(expired);
        await _context.SaveChangesAsync(cancellationToken).ConfigureAwait(false);

        return expired.Count;
    }

    private static IQueryable<OutboxMessage> EligibleQuery(IQueryable<OutboxMessage> messages, DateTime nowUtc) =>
        messages.Where(x => x.Status != OutboxStatus.Processed && !x.IsTerminal && x.NextAttemptAtUtc <= nowUtc &&
            (x.LeaseUntilUtc == null || x.LeaseUntilUtc <= nowUtc));

    private Task<OutboxMessage?> ReservedAsync(Guid id, Guid token, DateTime now, CancellationToken cancellationToken) =>
        _context.Set<OutboxMessage>().SingleOrDefaultAsync(x => x.Id == id && x.LeaseToken == token && x.LeaseUntilUtc > now && x.Status != OutboxStatus.Processed, cancellationToken);

    private async ValueTask<bool> SaveVersionAsync(OutboxMessage message, CancellationToken cancellationToken)
    {
        message.Version++;

        try
        {
            await _context.SaveChangesAsync(cancellationToken).ConfigureAwait(false);

            return true;
        }
        catch (DbUpdateConcurrencyException)
        {
            _context.Entry(message).State = EntityState.Detached;

            return false;
        }
        catch
        {
            _context.Entry(message).State = EntityState.Detached;

            throw;
        }
    }
}
