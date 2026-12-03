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

`ProducerOnly` saves messages; `ConsumerProducer` also starts the worker. Manual dispatch uses the same confirmation flow (`IOutboxExecutionPersistence`). For custom registration updates, see the [4.0.0 migration guide](../../README.md#upgrading-to-400).

## Configuration and usage

These example variables come from your application: `services`, `configuration`, `connection`, `ct`, `order` and `topicId`. Register your `DbContext` with `UseNpgsql` and map `model.AddOutbox()` in `OnModelCreating`.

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

* **Retention:** the `ConsumerProducer` worker removes processed records in limited batches (`Advanced.CleanupInterval`, `Advanced.CleanupBatchSize`). The expiration index supports these queries.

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

* `InitializeAsync` can run repeatedly (it is idempotent). It creates the `outbox` table if needed and adds missing indexes (`ix_outbox_dispatch`, `ix_outbox_ready`, `ix_outbox_retry`, `ix_outbox_aggregate`, `ix_outbox_lease`, `ix_outbox_expiration`) without changing other tables.

  Run it once per deployment step with credentials that allow creating tables and indexes (DDL).

* **Existing databases:** `InitializeAsync` does not add columns to an existing table. Before deploying versions with `DestinationKind` (`Transport = 0`, `Handler = 1`), `ProjectId` and `AttributesJson`, apply a reviewed EF migration or equivalent DDL on your Outbox table:

```sql
ALTER TABLE outbox ADD COLUMN "DestinationKind" integer NOT NULL DEFAULT 0;
ALTER TABLE outbox ADD COLUMN "ProjectId" varchar(256) NULL;
ALTER TABLE outbox ADD COLUMN "AttributesJson" text NULL;
```

## Worker database operations

- **Reservation:** one statement with `FOR UPDATE SKIP LOCKED` and `UPDATE ... RETURNING` selects messages and writes their leases. Requires PostgreSQL 13+ (`gen_random_uuid()`).
- **Updates:** renewal, completion and failure require the ID, current token and valid lease; each success increments `Version`. They do not call `SaveChanges` or save pending application entities.
- **Concurrency:** reservation ends before delivery. Locked rows are skipped; priority and age order available rows, without guaranteeing completion order.
- **EF model:** table, schema and column names follow your mapping. Global filters or custom converters automatically use EF acquisition; other transitions remain conditional. This path differs from the standard mapping measured in the benchmark.

Run schema initialization to add `ix_outbox_ready` and `ix_outbox_retry`. Use your own migrations for customized tables. The application still controls the publication transaction.

## Requirements

- An application targeting .NET 10 or .NET 11.

- Access to a PostgreSQL database and an EF Core context configured with Npgsql. Schema initialization needs permission to create the Outbox table and indexes; existing tables require the migrations described above.

- For development, use the .NET 11 SDK in [global.json](../../global.json) and .NET 10 targeting support. The playground and integration tests also require Docker. See the [playground guide](../../playground/README.md).

## Contributing

See [CONTRIBUTING.md](../../CONTRIBUTING.md) for setup, Cake builds, tests and coverage conventions. Dependencies are listed in [Directory.Packages.props](../../Directory.Packages.props).

## License

Distributed under the **Apache License 2.0**. See [LICENSE](../../LICENSE) for all terms: permissions, redistribution conditions, and limits on warranty and liability.
