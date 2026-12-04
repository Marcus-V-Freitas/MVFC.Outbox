# MVFC.Outbox.MongoDB

> 🇧🇷 [Leia em Português](README.pt-BR.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.MongoDB)](https://www.nuget.org/packages/MVFC.Outbox.MongoDB)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.MongoDB)](https://www.nuget.org/packages/MVFC.Outbox.MongoDB)

[Main guide](../../README.md) · [Playground](../../playground/README.md)

Stores Outbox messages using the native MongoDB Driver. Supports transactional batches, atomic message reservations with find-and-update, and TTL indexes.

Supports .NET 10 and .NET 11.

```sh
dotnet add package MVFC.Outbox.MongoDB
```

`ProducerOnly` saves messages; `ConsumerProducer` also starts the worker. Manual dispatch uses the same confirmation flow (`IOutboxExecutionPersistence`). For custom registration updates, see the [4.0.0 migration guide](../../README.md#upgrading-to-400).

## Configuration and usage

These example variables come from your application: `services`, `configuration`, `connection`, `ct`, `order` and `topicId`. Register services before building the host.

Resolve `IMongoClient`, `IOutboxPublisher` and `MongoOutboxSession` from the **same dependency injection (DI) scope**.

```csharp
using MVFC.Outbox.Extensions;
using MVFC.Outbox.MongoDB;
using MVFC.Outbox.MongoDB.Extensions;
using MVFC.Outbox.Publishing;
using Microsoft.Extensions.DependencyInjection;
using MongoDB.Driver;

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

* **External session (`MongoOutboxSession`):** create the session with the **same `IMongoClient`** used by the Outbox and associate it with the same dependency injection (DI) scope. `EnqueueAsync` returns `Staged`. Aborting the transaction rolls back the messages.

  Keep the associated session active for later enqueue calls in that scope.

* **No external session:** `EnqueueAsync` saves the entire batch in its own MongoDB transaction and returns `Persisted`. This transaction does not include separate business writes.

* **Requirements:** MongoDB transactions require a **replica set or sharded cluster**, and collections must exist before starting the transaction.

* **Leases:** claims use atomic `findOneAndUpdate`, preventing competing workers from reserving the same message.

## Schema initialization, TTL and existing collections

When `AddOutbox(...UseMongoDB...)` is registered, resolve `IOutboxSchemaInitializer` directly. To initialize the schema in a separate step, without configuring topics or starting a worker, use `AddMongoDBOutboxSchema`:

```csharp
using MVFC.Outbox.MongoDB;
using MVFC.Outbox.MongoDB.Extensions;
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

* **Indexes & TTL:** `InitializeAsync` creates the collection and indexes for dispatch, aggregate queries and lease expiration. It also creates a single-field **TTL index** on `ExpiresAtUtc` with `expireAfterSeconds: 0`. Only `Processed` records receive `ExpiresAtUtc`.

  MongoDB's TTL monitor removes expired records asynchronously.

* **Existing collections:** documents without `ProjectId` or `Attributes` remain readable (default project routing, no custom attributes). If migrating older documents that lack `DestinationKind` (`Transport = 0`, `Handler = 1`), fill in the missing field before deployment:

```javascript
db.outbox.updateMany(
  { DestinationKind: { $exists: false } },
  { $set: { DestinationKind: 0 } }
);
```

## Ordered acquisition indexes

`FindOneAndUpdate` reserves each message atomically, generates a token and increments `Version`. Renewal, completion and failure require the current token and a valid lease. Date and lease filters remain unchanged.

Before starting workers, run `IOutboxSchemaInitializer.InitializeAsync`. It keeps existing indexes, including TTL, and adds:

| Index | Ordering |
|---|---|
| `ix_outbox_ready` | Status, priority, queue age and ID for new messages. |
| `ix_outbox_retry` | The same keys, with the status direction used for retries. |

`IsTerminal` follows the sort keys. Its filter accepts values other than `true`, including a missing field; placing it first would prevent using the index ordering.

Validate plans with realistic delayed messages and active leases: indexes do not guarantee linear scaling. No new MongoDB 8 requirement or application lock is introduced.

## Upgrading to 6.0.0

Stop producers, workers and administrative writes; back up before migrating. This script starts from the default 5.x schema. Use your own migration for custom tables, schemas or physical fields. Recompile consumers with `EventType`, `Attributes`, `RetryCount` and `Error`. See the [contract and rollback](../../README.md#upgrading-to-600).

```javascript
const fields = [
  ["TopicId", "EventType"],
  ["AttributesJson", "Attributes"],
  ["Attempts", "RetryCount"],
  ["LastErrorCode", "Error"]
];

for (const [from, to] of fields) {
  if (db.outbox.findOne({ [from]: { $exists: true }, [to]: { $exists: true } }, { _id: 1 }) !== null) {
    throw new Error(`Conflicting fields: ${from} / ${to}`);
  }
}

for (const [from, to] of fields) {
  db.outbox.updateMany({ [from]: { $exists: true } }, { $rename: { [from]: to } });
}

db.outbox.updateMany(
  { ClaimedAtUtc: { $exists: false } },
  { $set: { ClaimedAtUtc: null } }
);
```

Select the correct database in mongosh. The script rejects documents containing both an old name and its replacement to prevent overwrites. Missing fields are ignored and reruns do not overwrite new fields. Historical `ClaimedAtUtc` stays null; the next acquisition records it. Existing indexes do not need renaming.

## Requirements

- An application targeting .NET 10 or .NET 11.

- Access to MongoDB through MongoDB.Driver. Transactional publication requires a replica set or sharded cluster; a standalone server does not support these transactions.

- For development, use the .NET 11 SDK in [global.json](../../global.json) and .NET 10 targeting support. The playground and integration tests also require Docker. See the [playground guide](../../playground/README.md).

## Contributing

See [CONTRIBUTING.md](../../CONTRIBUTING.md) for setup, Cake builds, tests and coverage conventions. Dependencies are listed in [Directory.Packages.props](../../Directory.Packages.props).

## License

Distributed under the **Apache License 2.0**. See [LICENSE](../../LICENSE) for all terms: permissions, redistribution conditions, and limits on warranty and liability.
