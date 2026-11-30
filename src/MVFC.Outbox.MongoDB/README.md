# MVFC.Outbox.MongoDB

[Português](README.pt-BR.md) · [Main guide](../../README.md) · [Playground](../../playground/README.md) · [Apache-2.0](../../LICENSE)

Native MongoDB Driver Outbox provider with transactional batches, atomic find-and-update leases and TTL indexes.

Supports .NET 10 and .NET 11.

```sh
dotnet add package MVFC.Outbox.MongoDB
```

## Configuration and usage

Snippets use application services and variables: `services`, `configuration`, `connection`, `ct`, `order` and `topicId`. Register services before building the host and resolve `IMongoClient`, `IOutboxPublisher` and `MongoOutboxSession` from the **same DI scope**.

```csharp
using Microsoft.Extensions.DependencyInjection;
using MongoDB.Driver;
using MVFC.Outbox.DependencyInjection;
using MVFC.Outbox.MongoDB;
using MVFC.Outbox.Publishing;

services.AddOutbox(configuration, outbox => outbox.ProducerOnly()
    .MapAggregate<Order, Guid>(order => order.Id, "order")
    .UseMongoDB(mongo =>
    {
        mongo.ConnectionString = connection;
        mongo.DatabaseName = "orders";
        mongo.CollectionName = "outbox";
    }));

// Resolve these services from the SAME DI scope.
var client = scope.ServiceProvider.GetRequiredService<IMongoClient>();
var publisher = scope.ServiceProvider.GetRequiredService<IOutboxPublisher>();
var outboxSession = scope.ServiceProvider.GetRequiredService<MongoOutboxSession>();
using var transaction = await client.StartSessionAsync(cancellationToken: ct);
transaction.StartTransaction();
outboxSession.Enlist(transaction);

await client.GetDatabase("orders").GetCollection<Order>("orders")
    .InsertOneAsync(transaction, order, cancellationToken: ct);
var receipt = await publisher.For(order).To(topicId).EnqueueAsync(ct); // WriteState = Staged
await transaction.CommitTransactionAsync(ct);
```

```csharp
using MongoDB.Bson;
using MongoDB.Bson.Serialization.Attributes;

public sealed class Order
{
    [BsonGuidRepresentation(GuidRepresentation.Standard)]
    public Guid Id { get; set; }

    public decimal Total { get; set; }
}
```

## Transactions and concurrency

* **External session (`MongoOutboxSession`):** obtain the session from the **same `IMongoClient`** used by the Outbox and enlist it in the same DI scope. `EnqueueAsync` returns `Staged`, rolls back if the caller aborts, and requires the enlisted session to remain active for subsequent enqueue calls in that scope.
* **No external session:** `EnqueueAsync` inserts the entire batch in its own MongoDB transaction and returns `Persisted` (it does not protect separate business writes).
* **Requirements:** MongoDB transactions require a **replica set or sharded cluster**, and collections must exist before starting the transaction.
* **Leases:** claims use atomic `findOneAndUpdate`, preventing competing workers from reserving the same message.

## Schema initialization, TTL and existing collections

When `AddOutbox(...UseMongoDB...)` is registered, resolve `IOutboxSchemaInitializer` directly. For a dedicated initialization step without topics or a worker, use `AddMongoDBOutboxSchema`:

```csharp
using MVFC.Outbox.MongoDB;
using MVFC.Outbox.Persistence;

services.AddMongoDBOutboxSchema(mongo =>
{
    mongo.ConnectionString = connection;
    mongo.DatabaseName = "orders";
    mongo.CollectionName = "outbox";
});
await using var scope = provider.CreateAsyncScope();
await scope.ServiceProvider.GetRequiredService<IOutboxSchemaInitializer>().InitializeAsync(ct);
```

* **Indexes & TTL:** `InitializeAsync` creates the collection and indexes for dispatch, aggregate lookup, lease expiry, and a single-field **TTL index** on `ExpiresAtUtc` with `expireAfterSeconds: 0`. Only `Processed` records receive `ExpiresAtUtc`; MongoDB's TTL monitor removes them asynchronously.
* **Existing collections:** documents without `ProjectId` or `AttributesJson` remain readable (default project routing, no custom attributes). If migrating older documents that lack `DestinationKind` (`Transport = 0`, `Handler = 1`), backfill them before deployment:

```javascript
db.outbox.updateMany(
  { DestinationKind: { $exists: false } },
  { $set: { DestinationKind: 0 } }
);
```
