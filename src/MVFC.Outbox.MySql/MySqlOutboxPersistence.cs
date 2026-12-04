using System.Data;
using System.Runtime.CompilerServices;
using Microsoft.EntityFrameworkCore;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Messages;

namespace MVFC.Outbox.MySql;

/// <summary>Reserves available rows in a short transaction that ends before message execution.</summary>
public sealed class MySqlOutboxPersistence<TContext>(TContext context) : RelationalOutboxPersistence<TContext>(context)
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

        var statement = $"SELECT * FROM {sql.Table} WHERE {sql.Eligible} ORDER BY {sql.Order(retriesFirst)} LIMIT {{3}} FOR UPDATE SKIP LOCKED";

        return await Context.Database.CreateExecutionStrategy().ExecuteAsync(async token =>
        {
            var transaction = await Context.Database.BeginTransactionAsync(IsolationLevel.ReadCommitted, token).ConfigureAwait(false);

            await using (transaction.ConfigureAwait(false))
            {
                var claimed = await Context.Set<OutboxMessage>().FromSql(FormattableStringFactory.Create(statement, (int)OutboxStatus.Processed, false, nowUtc, count))
                    .AsNoTracking().ToListAsync(token).ConfigureAwait(false);

                foreach (var message in claimed)
                {
                    message.LeaseToken = Guid.NewGuid();
                    message.ClaimedAtUtc = nowUtc;
                    message.LeaseUntilUtc = nowUtc + leaseDuration;
                    message.Version++;

                    await Context.Set<OutboxMessage>().Where(x => x.Id == message.Id).ExecuteUpdateAsync(setters => setters
                        .SetProperty(x => x.LeaseToken, message.LeaseToken)
                        .SetProperty(x => x.ClaimedAtUtc, message.ClaimedAtUtc)
                        .SetProperty(x => x.LeaseUntilUtc, message.LeaseUntilUtc)
                        .SetProperty(x => x.Version, x => x.Version + 1), token).ConfigureAwait(false);
                }

                await transaction.CommitAsync(token).ConfigureAwait(false);

                return (IReadOnlyList<OutboxMessage>)claimed;
            }
        }, cancellationToken).ConfigureAwait(false);
    }
}
