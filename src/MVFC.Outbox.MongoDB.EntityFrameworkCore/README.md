# MVFC.Outbox.MongoDB.EntityFrameworkCore

> 🇧🇷 [Leia em Português](README.pt-BR.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.MongoDB.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.MongoDB.EntityFrameworkCore)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.MongoDB.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.MongoDB.EntityFrameworkCore)

[Main guide](../../README.md) · [Playground](../../playground/README.md)

MongoDB Outbox CRUD through EF Core, using the native MongoDB driver for schema and index provisioning.

Supports .NET 10 and .NET 11. Both framework targets share EF Core 10 to match the MongoDB EF Core provider line.

```sh
dotnet add package MVFC.Outbox.MongoDB.EntityFrameworkCore
```

## Configuration and usage

Snippets use application services and variables: `services`, `configuration`, `connection`, `ct`, `order` and `topicId`. Register your `DbContext` with `UseMongoDB`, map `model.AddOutbox().ToCollection("outbox")` in `OnModelCreating`, and align `ConnectionString`, `DatabaseName` and `CollectionName` between `UseMongoDB` and `UseMongoDBEntityFramework`.

```csharp
using Microsoft.Extensions.DependencyInjection;
using Microsoft.EntityFrameworkCore;
using MongoDB.EntityFrameworkCore.Extensions;
using MongoDB.EntityFrameworkCore.Metadata;
using MVFC.Outbox.DependencyInjection;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.MongoDB.EntityFrameworkCore;
using MVFC.Outbox.Publishing;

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

* **Runtime & transactions:** CRUD uses the shared EF Core adapter (with `Version` optimistic concurrency); `EnqueueAsync` returns `Staged` and requires `SaveChangesAsync`/commit. MongoDB transactions require a **replica set or sharded cluster**.
* **Non-generic overload:** `UseMongoDBEntityFramework(mongo => ...)` creates a separate Outbox-only `DbContext` and does not share transactions with another business context.

## Dedicated index initialization and existing collections

When `AddOutbox(...UseMongoDBEntityFramework...)` is registered, resolve `IOutboxSchemaInitializer` directly. For a dedicated initialization step without topics or a worker, use `AddMongoDBEntityFrameworkOutboxSchema`:

```csharp
using MVFC.Outbox.MongoDB.EntityFrameworkCore;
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

* `InitializeAsync` uses the native MongoDB driver to create the Outbox collection and indexes (including the TTL index on `ExpiresAtUtc` with `expireAfterSeconds: 0`); manage business collections separately.
* Documents without `ProjectId` or `AttributesJson` remain readable. For documents created before `DestinationKind` (`Transport = 0`, `Handler = 1`), backfill before deployment:

```javascript
db.outbox.updateMany(
  { DestinationKind: { $exists: false } },
  { $set: { DestinationKind: 0 } }
);
```

## Requirements

- A consumer application targeting .NET 10 or .NET 11.
- A MongoDB EF Core DbContext with the Outbox mapping. Transactional publication requires MongoDB configured as a replica set or sharded cluster.
- For development, the playground or integration tests: the .NET 11 SDK selected by [global.json](../../global.json), .NET 10 targeting support to build the packages, and Docker running. See the [playground guide](../../playground/README.md).

## Contributing

See [CONTRIBUTING.md](../../CONTRIBUTING.md) to prepare the environment, run the Cake build and follow the testing and coverage conventions. Dependency versions are centralized in [Directory.Packages.props](../../Directory.Packages.props).

## License

Distributed under the **Apache License 2.0**. See [LICENSE](../../LICENSE) for the complete terms, including permissions, redistribution conditions, and warranty and liability limitations.
