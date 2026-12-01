# MVFC.Outbox.MongoDB.EntityFrameworkCore

> 🇧🇷 [Leia em Português](README.pt-BR.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.MongoDB.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.MongoDB.EntityFrameworkCore)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.MongoDB.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.MongoDB.EntityFrameworkCore)

[Main guide](../../README.md) · [Playground](../../playground/README.md)

Reads and writes MongoDB Outbox records through EF Core. Uses the native MongoDB driver to create the collection and indexes.

Supports .NET 10 and .NET 11. Both targets use EF Core 10 for compatibility with the MongoDB EF Core provider.

```sh
dotnet add package MVFC.Outbox.MongoDB.EntityFrameworkCore
```

This provider implements `IOutboxExecutionPersistence`: manual dispatch and `ConsumerProducer` use the same execution and confirmation flow. `ProducerOnly` enqueues messages without starting the worker. Built-in registration is unchanged; see the [4.0.0 migration guide](../../README.md#upgrading-to-400) for renamed public types and custom providers.

## Configuration and usage

The examples use the application's services and variables: `services`, `configuration`, `connection`, `ct`, `order` and `topicId`. Register your `DbContext` with `UseMongoDB` and map `model.AddOutbox().ToCollection("outbox")` in `OnModelCreating`.

Use matching values for `ConnectionString`, `DatabaseName` and `CollectionName` in `UseMongoDB` and `UseMongoDBEntityFramework`.

```csharp
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.EntityFrameworkCore.Extensions;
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
        model.AddOutbox().ToCollection("outbox");
    }
}

public sealed record Order(Guid Id, decimal Total);
```

* **Runtime & transactions:** reads and writes use the shared EF Core adapter. The `Version` field detects conflicting updates through optimistic concurrency. `EnqueueAsync` returns `Staged`; call `SaveChangesAsync` and commit the transaction to save the messages.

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

* Documents without `ProjectId` or `AttributesJson` remain readable. For documents created before `DestinationKind` (`Transport = 0`, `Handler = 1`), fill in the missing field before deployment:

```javascript
db.outbox.updateMany(
  { DestinationKind: { $exists: false } },
  { $set: { DestinationKind: 0 } }
);
```

## Requirements

- An application targeting .NET 10 or .NET 11.

- A MongoDB EF Core DbContext with the Outbox mapping. Transactional publication requires MongoDB configured as a replica set or sharded cluster.

- For development, the playground and integration tests, use the .NET 11 SDK specified in [global.json](../../global.json).

  To build the packages, also install .NET 10 targeting support. Keep Docker running. See the [playground guide](../../playground/README.md).

## Contributing

See [CONTRIBUTING.md](../../CONTRIBUTING.md) to set up the environment, run the Cake build and follow the test and coverage conventions. Dependency versions are defined in [Directory.Packages.props](../../Directory.Packages.props).

## License

Distributed under the **Apache License 2.0**. See [LICENSE](../../LICENSE) for all terms: permissions, redistribution conditions, and limits on warranty and liability.
