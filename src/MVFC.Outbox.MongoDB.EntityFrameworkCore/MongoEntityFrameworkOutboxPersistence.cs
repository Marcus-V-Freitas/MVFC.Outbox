using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage.ValueConversion;
using MongoDB.Bson.Serialization;
using MongoDB.Driver;
using MongoDB.EntityFrameworkCore.Extensions;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Publishing;

namespace MVFC.Outbox.MongoDB.EntityFrameworkCore;

/// <summary>Stages through the application EF transaction and uses atomic native operations for worker transitions.</summary>
public sealed class MongoEntityFrameworkOutboxPersistence<TContext> : IOutboxExecutionPersistence, IOutboxBacklogReader
    where TContext : DbContext
{
    private readonly TContext _context;

    private readonly IOutboxExecutionPersistence _worker;

    public MongoEntityFrameworkOutboxPersistence(TContext context, IMongoClient client, MongoOutboxOptions options)
    {
        MongoOutboxSerialization.Register();

        _context = context;

        var entity = context.Model.FindEntityType(typeof(OutboxMessage))!;

        var map = BsonClassMap.LookupClassMap(typeof(OutboxMessage));

        var nativeMapping = entity.GetDeclaredQueryFilters().Count == 0 && entity.GetProperties().All(property =>
            map.GetMemberMap(property.Name) is { } member && property.GetElementName() == member.ElementName &&
            property.GetBsonRepresentation() is null &&
            property.GetValueConverter() is null or EnumToNumberConverter<OutboxStatus, int> or EnumToNumberConverter<OutboxDestinationKind, int>);

        var workerOptions = new MongoOutboxOptions()
        {
            ConnectionString = options.ConnectionString,
            DatabaseName = options.DatabaseName,
            CollectionName = entity.GetCollectionName(),
        };

        _worker = nativeMapping
            ? new MongoOutboxPersistence(client, workerOptions, new MongoOutboxSession())
            : new EntityFrameworkOutboxPersistence<TContext>(context);
    }

    public ValueTask<OutboxWriteState> StageAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        _context.Set<OutboxMessage>().AddRange(messages);

        return ValueTask.FromResult(OutboxWriteState.Staged);
    }

    public ValueTask<IReadOnlyList<OutboxMessage>> ClaimAsync(DateTime nowUtc, TimeSpan leaseDuration, int count, bool retriesFirst, CancellationToken cancellationToken) =>
        _worker.ClaimAsync(nowUtc, leaseDuration, count, retriesFirst, cancellationToken);

    public ValueTask<bool> RenewAsync(Guid id, Guid leaseToken, DateTime nowUtc, TimeSpan leaseDuration, CancellationToken cancellationToken) =>
        _worker.RenewAsync(id, leaseToken, nowUtc, leaseDuration, cancellationToken);

    public ValueTask<OutboxMessage?> ReadExecutionAsync(Guid id, CancellationToken cancellationToken) =>
        _worker.ReadExecutionAsync(id, cancellationToken);

    public ValueTask<bool> CompleteAsync(Guid id, Guid leaseToken, DateTime nowUtc, DateTime expiresAtUtc, CancellationToken cancellationToken) =>
        _worker.CompleteAsync(id, leaseToken, nowUtc, expiresAtUtc, cancellationToken);

    public ValueTask<bool> FailAsync(Guid id, Guid leaseToken, DateTime nowUtc, DateTime nextAttemptAtUtc, string errorCode, bool terminal, CancellationToken cancellationToken) =>
        _worker.FailAsync(id, leaseToken, nowUtc, nextAttemptAtUtc, errorCode, terminal, cancellationToken);

    public ValueTask<bool> RequeueAsync(Guid id, DateTime nowUtc, CancellationToken cancellationToken) =>
        _worker.RequeueAsync(id, nowUtc, cancellationToken);

    public ValueTask<IReadOnlyList<OutboxMessage>> GetErrorsAsync(int count, CancellationToken cancellationToken) =>
        _worker.GetErrorsAsync(count, cancellationToken);

    public ValueTask<OutboxBacklogSnapshot> ReadBacklogAsync(DateTime nowUtc, CancellationToken cancellationToken) =>
        ((IOutboxBacklogReader)_worker).ReadBacklogAsync(nowUtc, cancellationToken);

    public ValueTask<int> DeleteExpiredAsync(DateTime nowUtc, int count, CancellationToken cancellationToken) =>
        _worker.DeleteExpiredAsync(nowUtc, count, cancellationToken);
}
