using MongoDB.Driver;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Publishing;

namespace MVFC.Outbox.MongoDB;

public sealed class MongoOutboxPersistence : IOutboxExecutionPersistence, IOutboxBacklogReader
{
    private readonly IMongoClient _client;

    private readonly MongoOutboxSession _session;

    private readonly IMongoCollection<OutboxMessage> _collection;

    public MongoOutboxPersistence(IMongoClient client, MongoOutboxOptions options, MongoOutboxSession session)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(session);

        MongoOutboxSerialization.Register();

        _client = client;
        _session = session;
        _collection = client.GetDatabase(options.DatabaseName).GetCollection<OutboxMessage>(options.CollectionName);
    }

    public async ValueTask<bool> RenewAsync(Guid id, Guid leaseToken, DateTime nowUtc, TimeSpan leaseDuration, CancellationToken cancellationToken)
    {
        var update = Builders<OutboxMessage>.Update.Set(x => x.LeaseUntilUtc, nowUtc + leaseDuration).Inc(x => x.Version, 1);

        var result = await _collection.UpdateOneAsync(Reserved(id, leaseToken, nowUtc), update, cancellationToken: cancellationToken).ConfigureAwait(false);

        return result.ModifiedCount == 1;
    }

    public async ValueTask<OutboxMessage?> ReadExecutionAsync(Guid id, CancellationToken cancellationToken) =>
        await _collection.Find(x => x.Id == id).FirstOrDefaultAsync(cancellationToken).ConfigureAwait(false);

    public async ValueTask<OutboxWriteState> StageAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken cancellationToken)
    {
        if (_session.Current is { } enlisted)
        {
            if (!enlisted.IsInTransaction)
                throw new InvalidOperationException("The enlisted MongoDB transaction is no longer active.");

            await _collection.InsertManyAsync(enlisted, messages, cancellationToken: cancellationToken).ConfigureAwait(false);

            return OutboxWriteState.Staged;
        }

        using var session = await _client.StartSessionAsync(cancellationToken: cancellationToken).ConfigureAwait(false);

        await session.WithTransactionAsync(async (transaction, token) =>
        {
            await _collection.InsertManyAsync(transaction, messages, cancellationToken: token).ConfigureAwait(false);

            return true;
        }, cancellationToken: cancellationToken).ConfigureAwait(false);

        return OutboxWriteState.Persisted;
    }

    public async ValueTask<IReadOnlyList<OutboxMessage>> ClaimAsync(
        DateTime nowUtc, TimeSpan leaseDuration, int count, bool retriesFirst, CancellationToken cancellationToken)
    {
        var filter = Eligible(nowUtc);

        var sorts = Builders<OutboxMessage>.Sort;

        var sort = retriesFirst ? sorts.Descending(x => x.Status) : sorts.Ascending(x => x.Status);

        sort = sort.Descending(x => x.Priority).Ascending(x => x.QueuedAtUtc).Ascending(x => x.Id);

        List<OutboxMessage> result = [];

        for (var i = 0; i < count; i++)
        {
            var update = Builders<OutboxMessage>.Update.Set(x => x.LeaseToken, Guid.NewGuid())
                                                       .Set(x => x.ClaimedAtUtc, nowUtc)
                                                       .Set(x => x.LeaseUntilUtc, nowUtc + leaseDuration).Inc(x => x.Version, 1);

            var claimed = await _collection.FindOneAndUpdateAsync(filter, update,
                new FindOneAndUpdateOptions<OutboxMessage, OutboxMessage>()
                {
                    Sort = sort,
                    ReturnDocument = ReturnDocument.After,
                }, cancellationToken).ConfigureAwait(false);

            if (claimed is null)
                break;

            result.Add(claimed);
        }

        return result;
    }

    public async ValueTask<bool> CompleteAsync(Guid id, Guid leaseToken, DateTime nowUtc, DateTime expiresAtUtc, CancellationToken cancellationToken)
    {
        var update = Builders<OutboxMessage>.Update.Set(x => x.Status, OutboxStatus.Processed)
            .Set(x => x.ProcessedAtUtc, nowUtc).Set(x => x.ExpiresAtUtc, expiresAtUtc)
            .Set(x => x.Error, value: null).Set(x => x.LeaseToken, value: null).Set(x => x.LeaseUntilUtc, value: null)
            .Inc(x => x.Version, 1);

        var result = await _collection.UpdateOneAsync(Reserved(id, leaseToken, nowUtc), update,
            cancellationToken: cancellationToken).ConfigureAwait(false);

        return result.ModifiedCount == 1;
    }

    public async ValueTask<bool> FailAsync(Guid id, Guid leaseToken, DateTime nowUtc, DateTime nextAttemptAtUtc, string errorCode, bool terminal, CancellationToken cancellationToken)
    {
        var update = Builders<OutboxMessage>.Update.Set(x => x.Status, OutboxStatus.Error)
            .Inc(x => x.RetryCount, 1).Set(x => x.NextAttemptAtUtc, nextAttemptAtUtc).Set(x => x.QueuedAtUtc, nowUtc)
            .Set(x => x.Error, errorCode).Set(x => x.IsTerminal, terminal)
            .Set(x => x.LeaseToken, value: null).Set(x => x.LeaseUntilUtc, value: null).Inc(x => x.Version, 1);

        var result = await _collection.UpdateOneAsync(Reserved(id, leaseToken, nowUtc), update, cancellationToken: cancellationToken).ConfigureAwait(false);

        return result.ModifiedCount == 1;
    }

    public async ValueTask<bool> RequeueAsync(Guid id, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var filter = Builders<OutboxMessage>.Filter.Where(x => x.Id == id && x.Status == OutboxStatus.Error && (x.LeaseUntilUtc == null || x.LeaseUntilUtc <= nowUtc));

        var update = Builders<OutboxMessage>.Update.Set(x => x.Status, OutboxStatus.Pending)
            .Set(x => x.ClaimedAtUtc, value: null)
            .Set(x => x.RetryCount, 0).Set(x => x.IsTerminal, value: false).Set(x => x.NextAttemptAtUtc, nowUtc)
            .Set(x => x.QueuedAtUtc, nowUtc).Set(x => x.Error, value: null)
            .Set(x => x.LeaseToken, value: null).Set(x => x.LeaseUntilUtc, value: null).Inc(x => x.Version, 1);

        var result = await _collection.UpdateOneAsync(filter, update, cancellationToken: cancellationToken).ConfigureAwait(false);

        return result.ModifiedCount == 1;
    }

    public async ValueTask<IReadOnlyList<OutboxMessage>> GetErrorsAsync(int count, CancellationToken cancellationToken) =>
        await _collection.Find(x => x.Status == OutboxStatus.Error)
                         .SortBy(x => x.QueuedAtUtc)
                         .ThenBy(x => x.Id).Limit(count)
                         .ToListAsync(cancellationToken).ConfigureAwait(false);

    public async ValueTask<OutboxBacklogSnapshot> ReadBacklogAsync(DateTime nowUtc, CancellationToken cancellationToken)
    {
        var filter = Eligible(nowUtc);

        var count = await _collection.CountDocumentsAsync(filter, cancellationToken: cancellationToken).ConfigureAwait(false);

        var oldest = await _collection.Find(filter).SortBy(x => x.CreatedAtUtc).Limit(1)
            .FirstOrDefaultAsync(cancellationToken).ConfigureAwait(false);

        return new OutboxBacklogSnapshot(count, oldest?.CreatedAtUtc);
    }

    public async ValueTask<int> DeleteExpiredAsync(DateTime nowUtc, int count, CancellationToken cancellationToken)
    {
        var expired = await _collection.Find(x => x.Status == OutboxStatus.Processed && x.ExpiresAtUtc <= nowUtc)
                                       .SortBy(x => x.ExpiresAtUtc)
                                       .Limit(count)
                                       .Project(x => x.Id)
                                       .ToListAsync(cancellationToken).ConfigureAwait(false);

        var filter = Builders<OutboxMessage>.Filter.In(x => x.Id, expired) &
                     Builders<OutboxMessage>.Filter.Where(x => x.Status == OutboxStatus.Processed && x.ExpiresAtUtc <= nowUtc);

        var result = await _collection.DeleteManyAsync(filter, cancellationToken).ConfigureAwait(false);

        return checked((int)result.DeletedCount);
    }

    private static FilterDefinition<OutboxMessage> Eligible(DateTime nowUtc) =>
        Builders<OutboxMessage>.Filter.Where(x =>
            x.Status != OutboxStatus.Processed && !x.IsTerminal && x.NextAttemptAtUtc <= nowUtc &&
            (x.LeaseUntilUtc == null || x.LeaseUntilUtc <= nowUtc));

    private static FilterDefinition<OutboxMessage> Reserved(Guid id, Guid token, DateTime nowUtc) =>
        Builders<OutboxMessage>.Filter.Where(x => x.Id == id && x.LeaseToken == token &&
            x.LeaseUntilUtc > nowUtc && x.Status != OutboxStatus.Processed);
}
