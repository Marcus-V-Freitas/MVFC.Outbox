using System.Runtime.CompilerServices;
using Microsoft.EntityFrameworkCore;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Messages;

namespace MVFC.Outbox.PostgreSql;

/// <summary>Reserves available rows and returns their new leases in one PostgreSQL statement.</summary>
public sealed class PostgreSqlOutboxPersistence<TContext>(TContext context) : RelationalOutboxPersistence<TContext>(context)
    where TContext : DbContext
{
    public override async ValueTask<IReadOnlyList<OutboxMessage>> ClaimAsync(
        DateTime nowUtc, TimeSpan leaseDuration, int count, bool retriesFirst, CancellationToken cancellationToken)
    {
        var sql = new RelationalOutboxSql(Context);

        if (!sql.SupportsAtomicClaim)
        {
            return await base.ClaimAsync(nowUtc, leaseDuration, count, retriesFirst, cancellationToken).ConfigureAwait(false);
        }

        var id = sql.Column(nameof(OutboxMessage.Id));

        var statement = $"WITH candidates AS (SELECT {id} FROM {sql.Table} WHERE {sql.Eligible} " +
            $"ORDER BY {sql.Order(retriesFirst)} LIMIT {{3}} FOR UPDATE SKIP LOCKED) " +
            $"UPDATE {sql.Table} AS target SET {sql.Column(nameof(OutboxMessage.LeaseToken))} = gen_random_uuid(), " +
            $"{sql.Column(nameof(OutboxMessage.ClaimedAtUtc))} = {{2}}, " +
            $"{sql.Column(nameof(OutboxMessage.LeaseUntilUtc))} = {{4}}, " +
            $"{sql.Column(nameof(OutboxMessage.Version))} = target.{sql.Column(nameof(OutboxMessage.Version))} + 1 " +
            $"FROM candidates WHERE target.{id} = candidates.{id} RETURNING target.*";

        var claimed = await Context.Set<OutboxMessage>()
            .FromSql(FormattableStringFactory.Create(statement, (int)OutboxStatus.Processed, false, nowUtc, count, nowUtc + leaseDuration))
            .AsNoTracking().ToListAsync(cancellationToken).ConfigureAwait(false);

        var ordered = retriesFirst ? claimed.OrderByDescending(x => x.Status) : claimed.OrderBy(x => x.Status);

        return ordered.ThenByDescending(x => x.Priority).ThenBy(x => x.QueuedAtUtc).ThenBy(x => x.Id).ToArray();
    }
}
