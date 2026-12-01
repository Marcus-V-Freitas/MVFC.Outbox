using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Publishing;
using Microsoft.EntityFrameworkCore;

namespace MVFC.Outbox.EntityFrameworkCore;

/// <summary>Stages application writes; worker state transitions commit in their own scoped context.</summary>
public sealed class EntityFrameworkOutboxStore<TContext>(TContext context) : IOutboxStore, IOutboxBacklogReader, IOutboxExecutionStore where TContext : DbContext
{
    public bool SupportsCleanupBatching => context.Database.ProviderName != "MongoDB.EntityFrameworkCore";

    public async ValueTask<bool> RenewAsync(Guid id, Guid leaseToken, DateTime nowUtc, TimeSpan leaseDuration, CancellationToken cancellationToken)
    {
        var message = await ReservedAsync(id, leaseToken, nowUtc, cancellationToken).ConfigureAwait(false);

        if (message is null)
            return false;

        message.LeaseUntilUtc = nowUtc + leaseDuration;

        return await SaveVersionAsync(message, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<OutboxMessage?> ReadExecutionAsync(Guid id, CancellationToken cancellationToken) =>
        await context.Set<OutboxMessage>().AsNoTracking().SingleOrDefaultAsync(x => x.Id == id, cancellationToken).ConfigureAwait(false);

    public ValueTask<OutboxWriteState> StageAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        context.Set<OutboxMessage>().AddRange(messages);

        return ValueTask.FromResult(OutboxWriteState.Staged);
    }

    public async ValueTask<IReadOnlyList<OutboxMessage>> ClaimAsync(DateTime nowUtc, TimeSpan leaseDuration, int count, bool retriesFirst, CancellationToken cancellationToken)
    {
        var eligible = context.Set<OutboxMessage>().Where(x =>
            x.Status != OutboxStatus.Processed && !x.IsTerminal && x.NextAttemptAtUtc <= nowUtc &&
            (x.LeaseUntilUtc == null || x.LeaseUntilUtc <= nowUtc));

        var ordered = retriesFirst ? eligible.OrderByDescending(x => x.Status) : eligible.OrderBy(x => x.Status);
        var candidates = await ordered.ThenByDescending(x => x.Priority).ThenBy(x => x.QueuedAtUtc)
                                      .ThenBy(x => x.Id).Take(count).ToListAsync(cancellationToken).ConfigureAwait(false);

        List<OutboxMessage> claimed = [];

        foreach (var message in candidates)
        {
            message.LeaseToken = Guid.NewGuid();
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
        message.LastErrorCode = null;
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

        message.Attempts++;

        message.NextAttemptAtUtc = nextAttemptAtUtc;
        message.QueuedAtUtc = nowUtc;
        message.LastErrorCode = errorCode;
        message.IsTerminal = terminal;
        message.LeaseToken = null;
        message.LeaseUntilUtc = null;

        return await SaveVersionAsync(message, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<bool> RequeueAsync(Guid id, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var message = await context.Set<OutboxMessage>().SingleOrDefaultAsync(x => x.Id == id && x.Status == OutboxStatus.Error && (x.LeaseUntilUtc == null || x.LeaseUntilUtc <= nowUtc), cancellationToken).ConfigureAwait(false);

        if (message is null)
            return false;

        message.Status = OutboxStatus.Pending;
        message.Attempts = 0;
        message.IsTerminal = false;
        message.NextAttemptAtUtc = nowUtc;
        message.QueuedAtUtc = nowUtc;
        message.LastErrorCode = null;
        message.LeaseToken = null;
        message.LeaseUntilUtc = null;

        return await SaveVersionAsync(message, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<IReadOnlyList<OutboxMessage>> GetErrorsAsync(int count, CancellationToken cancellationToken) =>
        await context.Set<OutboxMessage>()
                     .AsNoTracking()
                     .Where(x => x.Status == OutboxStatus.Error)
                     .OrderBy(x => x.QueuedAtUtc).ThenBy(x => x.Id).Take(count)
                     .ToListAsync(cancellationToken).ConfigureAwait(false);

    public async ValueTask<OutboxBacklogSnapshot> ReadBacklogAsync(DateTime nowUtc, CancellationToken cancellationToken)
    {
        var query = context.Set<OutboxMessage>()
                           .AsNoTracking()
                           .Where(x =>x.Status != OutboxStatus.Processed && !x.IsTerminal && x.NextAttemptAtUtc <= nowUtc && (x.LeaseUntilUtc == null || x.LeaseUntilUtc <= nowUtc));

        var count = await query.LongCountAsync(cancellationToken)
                               .ConfigureAwait(false);

        var oldest = await query.OrderBy(x => x.CreatedAtUtc)
                                .Select(x => (DateTime?)x.CreatedAtUtc)
                                .FirstOrDefaultAsync(cancellationToken)
                                .ConfigureAwait(false);

        return new(count, oldest);
    }

    public async ValueTask<int> DeleteExpiredAsync(DateTime nowUtc, int count, CancellationToken cancellationToken)
    {
        var expired = await context.Set<OutboxMessage>().Where(x => x.Status == OutboxStatus.Processed && x.ExpiresAtUtc <= nowUtc)
                                   .OrderBy(x => x.ExpiresAtUtc)
                                   .Take(count)
                                   .ToListAsync(cancellationToken)
                                   .ConfigureAwait(false);

        context.RemoveRange(expired);
        await context.SaveChangesAsync(cancellationToken).ConfigureAwait(false);

        return expired.Count;
    }

    private Task<OutboxMessage?> ReservedAsync(Guid id, Guid token, DateTime now, CancellationToken cancellationToken) =>
        context.Set<OutboxMessage>().SingleOrDefaultAsync(x => x.Id == id && x.LeaseToken == token && x.LeaseUntilUtc > now && x.Status != OutboxStatus.Processed, cancellationToken);

    private async ValueTask<bool> SaveVersionAsync(OutboxMessage message, CancellationToken cancellationToken)
    {
        message.Version++;

        try
        {
            await context.SaveChangesAsync(cancellationToken).ConfigureAwait(false);

            return true;
        }
        catch (DbUpdateConcurrencyException)
        {
            context.Entry(message).State = EntityState.Detached;

            return false;
        }
        catch
        {
            context.Entry(message).State = EntityState.Detached;

            throw;
        }
    }
}