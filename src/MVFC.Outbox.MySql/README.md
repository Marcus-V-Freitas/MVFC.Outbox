# MVFC.Outbox.MySql

> 🇧🇷 [Leia em Português](README.pt-BR.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.MySql)](https://www.nuget.org/packages/MVFC.Outbox.MySql)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.MySql)](https://www.nuget.org/packages/MVFC.Outbox.MySql)

[Main guide](../../README.md) · [Playground](../../playground/README.md)

MySQL Outbox provider using Oracle's MySQL EF Core integration (`MySql.EntityFrameworkCore`).

Supports .NET 10 and .NET 11.

```sh
dotnet add package MVFC.Outbox.MySql
```

This provider implements `IOutboxExecutionPersistence`: manual dispatch and `ConsumerProducer` use the same execution and confirmation flow. `ProducerOnly` enqueues messages without starting the worker. Built-in registration is unchanged; see the [4.0.0 migration guide](../../README.md#upgrading-to-400) for renamed public types and custom providers.

## Configuration and usage

The examples use the application's services and variables: `services`, `configuration`, `connection`, `ct`, `order` and `topicId`. Register your `DbContext` with `UseMySQL` and map `model.AddOutbox()` in `OnModelCreating`.

Resolve `IOutboxPublisher` and `ApplicationDbContext` in the same dependency injection (DI) scope.

```csharp
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.EntityFrameworkCore.Extensions;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.MySql;
using MVFC.Outbox.MySql.Extensions;
using MVFC.Outbox.Publishing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

services.AddDbContext<ApplicationDbContext>(db => db.UseMySQL(connection));
services.AddOutbox(configuration, outbox => outbox.ProducerOnly()
    .MapAggregate<Order, Guid>(order => order.Id, "order")
    .UseMySql<ApplicationDbContext>(connection));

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

* **Using your application's context:** `UseMySql<ApplicationDbContext>(connection)` uses your application's `DbContext` and transaction. `EnqueueAsync` returns `Staged`; call `SaveChangesAsync` and commit to save the messages.

  `UseMySql(connection)`, without a context type, uses a separate Outbox-only context.

* **Retention:** the worker removes processed records in limited batches (`CleanupInterval`, `CleanupBatchSize`). MySQL does not use native TTL for this cleanup.

## Schema initialization and existing databases

Create the database before initializing the Outbox schema. When `AddOutbox(...UseMySql...)` is registered, resolve `IOutboxSchemaInitializer` directly. To initialize the schema in a separate deployment step, without configuring topics or starting a worker, use `AddMySqlOutboxSchema`:

```csharp
using MVFC.Outbox.MySql;
using MVFC.Outbox.MySql.Extensions;
using MVFC.Outbox.Persistence;

services.AddMySqlOutboxSchema(connection);
await using var scope = provider.CreateAsyncScope();
await scope.ServiceProvider.GetRequiredService<IOutboxSchemaInitializer>().InitializeAsync(ct);
```

* `InitializeAsync` can run repeatedly (it is idempotent). It creates the `outbox` table if needed and adds missing indexes (`ix_outbox_dispatch`, `ix_outbox_aggregate`, `ix_outbox_lease`, `ix_outbox_expiration`) without changing other tables.

  Run it once per deployment step with credentials that allow creating tables and indexes (DDL).

* **Existing databases:** `InitializeAsync` does not add columns to an existing table. Before deploying versions with `DestinationKind` (`Transport = 0`, `Handler = 1`), `ProjectId` and `AttributesJson`, apply a reviewed EF migration or equivalent DDL (only when columns are missing):

```sql
ALTER TABLE outbox
    ADD COLUMN DestinationKind int NOT NULL DEFAULT 0,
    ADD COLUMN ProjectId varchar(256) NULL,
    ADD COLUMN AttributesJson longtext NULL;
```

## Requirements

- An application targeting .NET 10 or .NET 11.

- Access to a MySQL database with transactional tables and an EF Core context configured with the MySQL provider. Schema initialization needs permission to create the Outbox table and indexes.

- For development, the playground and integration tests, use the .NET 11 SDK specified in [global.json](../../global.json).

  To build the packages, also install .NET 10 targeting support. Keep Docker running. See the [playground guide](../../playground/README.md).

## Contributing

See [CONTRIBUTING.md](../../CONTRIBUTING.md) to set up the environment, run the Cake build and follow the test and coverage conventions. Dependency versions are defined in [Directory.Packages.props](../../Directory.Packages.props).

## License

Distributed under the **Apache License 2.0**. See [LICENSE](../../LICENSE) for all terms: permissions, redistribution conditions, and limits on warranty and liability.
