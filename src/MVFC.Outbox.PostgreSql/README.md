# MVFC.Outbox.PostgreSql

> 🇧🇷 [Leia em Português](README.pt-BR.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.PostgreSql)](https://www.nuget.org/packages/MVFC.Outbox.PostgreSql)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.PostgreSql)](https://www.nuget.org/packages/MVFC.Outbox.PostgreSql)

[Main guide](../../README.md) · [Playground](../../playground/README.md)

PostgreSQL Outbox provider using EF Core and Npgsql.

Supports .NET 10 and .NET 11.

```sh
dotnet add package MVFC.Outbox.PostgreSql
```

This provider implements `IOutboxExecutionPersistence`: manual dispatch and `ConsumerProducer` use the same execution and confirmation flow. `ProducerOnly` enqueues messages without starting the worker. Built-in registration is unchanged; see the [4.0.0 migration guide](../../README.md#upgrading-to-400) for renamed public types and custom providers.

## Configuration and usage

The examples use the application's services and variables: `services`, `configuration`, `connection`, `ct`, `order` and `topicId`. Register your `DbContext` with `UseNpgsql` and map `model.AddOutbox()` in `OnModelCreating`.

Resolve `IOutboxPublisher` and `ApplicationDbContext` in the same dependency injection (DI) scope.

```csharp
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.EntityFrameworkCore.Extensions;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.PostgreSql;
using MVFC.Outbox.PostgreSql.Extensions;
using MVFC.Outbox.Publishing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

services.AddDbContext<ApplicationDbContext>(db => db.UseNpgsql(connection));
services.AddOutbox(configuration, outbox => outbox.ProducerOnly()
    .MapAggregate<Order, Guid>(order => order.Id, "order")
    .UsePostgreSql<ApplicationDbContext>(connection));

// Same scoped ApplicationDbContext used by the publisher:
await using var transaction = await database.Database.BeginTransactionAsync(ct);
database.Orders.Add(order);
await publisher.For(order).To(topicId).EnqueueAsync(ct);
await publisher.ForEach(otherOrders).To(topicId).EnqueueAsync(ct);
await database.SaveChangesAsync(ct);
await transaction.CommitAsync(ct);

public sealed class ApplicationDbContext(DbContextOptions<ApplicationDbContext> options)
    : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();

    protected override void OnModelCreating(ModelBuilder model)
    {
        model.Entity<Order>().HasKey(order => order.Id);
        model.AddOutbox().ToTable("outbox");
    }
}

public sealed record Order(Guid Id, decimal Total);
```

* **Using your application's context:** `UsePostgreSql<ApplicationDbContext>(connection)` uses your application's `DbContext` and transaction. `EnqueueAsync` returns `Staged`; call `SaveChangesAsync` and commit to save the messages.

  `UsePostgreSql(connection)`, without a context type, uses a separate Outbox-only context. It does not automatically join another context's transaction.

* **Retention:** the `ConsumerProducer` worker removes processed records in limited batches (`CleanupInterval`, `CleanupBatchSize`). The expiration index supports these queries.

## Schema initialization and existing databases

Create the database before initializing the Outbox schema. When `AddOutbox(...UsePostgreSql...)` is registered, resolve `IOutboxSchemaInitializer` directly.

To initialize the schema in a separate deployment step, without configuring topics or starting a worker, use `AddPostgreSqlOutboxSchema`:

```csharp
using MVFC.Outbox.Persistence;
using MVFC.Outbox.PostgreSql;
using MVFC.Outbox.PostgreSql.Extensions;

services.AddPostgreSqlOutboxSchema(connection);
await using var scope = provider.CreateAsyncScope();
await scope.ServiceProvider.GetRequiredService<IOutboxSchemaInitializer>().InitializeAsync(ct);
```

* `InitializeAsync` can run repeatedly (it is idempotent). It creates the `outbox` table if needed and adds missing indexes (`ix_outbox_dispatch`, `ix_outbox_aggregate`, `ix_outbox_lease`, `ix_outbox_expiration`) without changing other tables.

  Run it once per deployment step with credentials that allow creating tables and indexes (DDL).

* **Existing databases:** `InitializeAsync` does not add columns to an existing table. Before deploying versions with `DestinationKind` (`Transport = 0`, `Handler = 1`), `ProjectId` and `AttributesJson`, apply a reviewed EF migration or equivalent DDL on your Outbox table:

```sql
ALTER TABLE outbox ADD COLUMN "DestinationKind" integer NOT NULL DEFAULT 0;
ALTER TABLE outbox ADD COLUMN "ProjectId" varchar(256) NULL;
ALTER TABLE outbox ADD COLUMN "AttributesJson" text NULL;
```

## Requirements

- An application targeting .NET 10 or .NET 11.

- Access to a PostgreSQL database and an EF Core context configured with Npgsql. Schema initialization needs permission to create the Outbox table and indexes; existing tables require the migrations described above.

- For development, the playground and integration tests, use the .NET 11 SDK specified in [global.json](../../global.json).

  To build the packages, also install .NET 10 targeting support. Keep Docker running. See the [playground guide](../../playground/README.md).

## Contributing

See [CONTRIBUTING.md](../../CONTRIBUTING.md) to set up the environment, run the Cake build and follow the test and coverage conventions. Dependency versions are defined in [Directory.Packages.props](../../Directory.Packages.props).

## License

Distributed under the **Apache License 2.0**. See [LICENSE](../../LICENSE) for all terms: permissions, redistribution conditions, and limits on warranty and liability.
