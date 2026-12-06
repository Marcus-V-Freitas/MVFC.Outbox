# MVFC.Outbox.MongoDB.EntityFrameworkCore

> 🇧🇷 [Leia em Português](README.pt-BR.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.MongoDB.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.MongoDB.EntityFrameworkCore)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.MongoDB.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.MongoDB.EntityFrameworkCore)

[Main guide](../../README.md) · [Playground](../../playground/README.md)

Stages MongoDB Outbox records through EF Core in the application's transaction. Uses the native MongoDB driver for worker operations with the shared BSON mapping, and for collection and index initialization.

Supports .NET 10 and .NET 11. Both targets use EF Core 10 for compatibility with the MongoDB EF Core provider.

```sh
dotnet add package MVFC.Outbox.MongoDB.EntityFrameworkCore
```

`ProducerOnly` saves messages; `ConsumerProducer` also starts the worker. Manual dispatch uses the same confirmation flow (`IOutboxExecutionPersistence`). For custom registration updates, see the [4.0.0 migration guide](../../README.md#upgrading-to-400).

## Configuration and usage

These example variables come from your application: `services`, `configuration`, `connection`, `ct`, `order` and `topicId`. Register your `DbContext` with `UseMongoDB` and map `model.AddOutboxCollection()` in `OnModelCreating`.

Use the same connection and database in `UseMongoDB` and `UseMongoDBEntityFramework`. For a custom collection, pair `model.AddOutboxCollection("my_outbox")` with `mongo.CollectionName = "my_outbox"` in the provider options. If you initialize indexes separately, use the same `CollectionName` there too: the worker follows the EF model, while the initializer uses the configured collection to create indexes, including TTL.

```csharp
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.MongoDB.EntityFrameworkCore;
using MVFC.Outbox.MongoDB.EntityFrameworkCore.Extensions;
using MVFC.Outbox.MongoDB.Extensions;
using MVFC.Outbox.Publishing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using MongoDB.EntityFrameworkCore.Extensions;
using MongoDB.EntityFrameworkCore.Metadata;

services.AddDbContext<ApplicationDbContext>(db => db.UseMongoDB(connection, "orders"));
services.AddOutbox(configuration, outbox => outbox.ProducerOnly()
    .MapAggregate<Order, Guid>(order => order.Id, "order")
    .UseMongoDBEntityFramework<ApplicationDbContext>(mongo =>
    {
        mongo.ConnectionString = connection;
        mongo.DatabaseName = "orders";
        mongo.CollectionName = "outbox";
    }));

// Same scoped ApplicationDbContext used by the publisher:
await using var transaction = await database.Database.BeginTransactionAsync(ct);
database.Orders.Add(order);
await publisher.For(order).To(topicId).EnqueueAsync(ct);
await database.SaveChangesAsync(ct);
await transaction.CommitAsync(ct);

public sealed class ApplicationDbContext(DbContextOptions<ApplicationDbContext> options)
    : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();

    protected override void OnModelCreating(ModelBuilder model)
    {
        model.Entity<Order>().HasKey(order => order.Id);
        model.Entity<Order>().ToCollection("orders");
        model.AddOutboxCollection();
    }
}

public sealed record Order(Guid Id, decimal Total);
```

* **Runtime & transactions:** `EnqueueAsync` returns `Staged`; call `SaveChangesAsync` and commit the transaction to save the messages. Worker operations use native conditional writes with the shared BSON mapping. Custom mappings retain EF reads and versioned saves, as described below.

  MongoDB transactions require a **replica set or sharded cluster**.

* **Without a context type:** `UseMongoDBEntityFramework(mongo => ...)` creates a separate Outbox-only `DbContext` and does not share transactions with another business context.

## Dedicated index initialization and existing collections

When `AddOutbox(...UseMongoDBEntityFramework...)` is registered, resolve `IOutboxSchemaInitializer` directly. To initialize the schema in a separate step, without configuring topics or starting a worker, use `AddMongoDBEntityFrameworkOutboxSchema`:

```csharp
using MVFC.Outbox.MongoDB.EntityFrameworkCore;
using MVFC.Outbox.MongoDB.EntityFrameworkCore.Extensions;
using MVFC.Outbox.Persistence;

services.AddMongoDBEntityFrameworkOutboxSchema(mongo =>
{
    mongo.ConnectionString = connection;
    mongo.DatabaseName = "orders";
    mongo.CollectionName = "outbox";
});
await using var scope = provider.CreateAsyncScope();
await scope.ServiceProvider.GetRequiredService<IOutboxSchemaInitializer>().InitializeAsync(ct);
```

* `InitializeAsync` uses the native MongoDB driver to create the Outbox collection and indexes, including the TTL index on `ExpiresAtUtc` with `expireAfterSeconds: 0`. Manage business collections separately.

* Documents without `ProjectId` or `Attributes` remain readable. For documents created before `DestinationKind` (`Transport = 0`, `Handler = 1`), fill in the missing field before deployment:

```javascript
db.outbox.updateMany(
  { DestinationKind: { $exists: false } },
  { $set: { DestinationKind: 0 } }
);
```

## Worker operations and custom mappings

| Stage | Behavior |
|---|---|
| Publication | Stages messages in the application's EF context. `SaveChangesAsync` and commit persist business data and the Outbox together. |
| Worker with standard mapping | Uses the native Driver to atomically reserve, renew, complete and record failures, without saving pending application entities. |
| Worker with custom mapping | Uses the EF adapter for renamed fields, converters, BSON representations, shadow properties or global filters. Selection is automatic; the execution flow stays the same. |

The collection name comes from the EF model. Configure the same database and collection in EF and schema initialization. Preserve the numeric status and version contracts when customizing storage.

Run initialization to add `ix_outbox_ready` and `ix_outbox_retry`. Custom physical fields require equivalent indexes managed by the application. These mappings do not use the native optimization measured in the benchmark.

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

- A MongoDB EF Core DbContext with the Outbox mapping. Transactional publication requires MongoDB configured as a replica set or sharded cluster.

- For development, use the .NET 11 SDK in [global.json](../../global.json) and .NET 10 targeting support. The playground and integration tests also require Docker. See the [playground guide](../../playground/README.md).

## Contributing

See [CONTRIBUTING.md](../../CONTRIBUTING.md) for setup, Cake builds, tests and coverage conventions. Dependencies are listed in [Directory.Packages.props](../../Directory.Packages.props).

## License

Distributed under the **Apache License 2.0**. See [LICENSE](../../LICENSE) for all terms: permissions, redistribution conditions, and limits on warranty and liability.
