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

## Configuration and usage

Snippets use application services and variables: `services`, `configuration`, `connection`, `ct`, `order` and `topicId`. Register your `DbContext` with `UseNpgsql`, map `model.AddOutbox()` in `OnModelCreating`, and resolve `IOutboxPublisher` and `ApplicationDbContext` in the same DI scope.

```csharp
using Microsoft.Extensions.DependencyInjection;
using Microsoft.EntityFrameworkCore;
using MVFC.Outbox.DependencyInjection;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Publishing;
using MVFC.Outbox.PostgreSql;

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

* **Generic vs non-generic overload:** `UsePostgreSql<ApplicationDbContext>(connection)` shares your application's `DbContext` and transaction (`EnqueueAsync` returns `Staged` and persists on `SaveChangesAsync`/commit). The non-generic `UsePostgreSql(connection)` uses an isolated Outbox-only context and does not automatically join another context's transaction.
* **Retention:** processed records are deleted by the `ConsumerProducer` worker in bounded batches (`CleanupInterval`, `CleanupBatchSize`), supported by the expiration index.

## Schema initialization and existing databases

The database must already exist. When `AddOutbox(...UsePostgreSql...)` is registered, resolve `IOutboxSchemaInitializer` directly. For a dedicated deployment step without topics or a worker, use `AddPostgreSqlOutboxSchema`:

```csharp
using MVFC.Outbox.PostgreSql;
using MVFC.Outbox.Persistence;

services.AddPostgreSqlOutboxSchema(connection);
await using var scope = provider.CreateAsyncScope();
await scope.ServiceProvider.GetRequiredService<IOutboxSchemaInitializer>().InitializeAsync(ct);
```

* `InitializeAsync` is idempotent, creates the `outbox` table if missing, and repairs missing indexes (`ix_outbox_dispatch`, `ix_outbox_aggregate`, `ix_outbox_lease`, `ix_outbox_expiration`) without modifying unrelated tables. Run it once per deployment step using a DDL-capable identity.
* **Existing databases:** `InitializeAsync` does not add columns to an existing table. Before deploying versions with `DestinationKind` (`Transport = 0`, `Handler = 1`), `ProjectId` and `AttributesJson`, apply a reviewed EF migration or equivalent DDL on your Outbox table:

```sql
ALTER TABLE outbox ADD COLUMN "DestinationKind" integer NOT NULL DEFAULT 0;
ALTER TABLE outbox ADD COLUMN "ProjectId" varchar(256) NULL;
ALTER TABLE outbox ADD COLUMN "AttributesJson" text NULL;
```

## Requirements

- A consumer application targeting .NET 10 or .NET 11.
- Access to a PostgreSQL database and an EF Core context configured with Npgsql. Schema initialization needs permission to create the Outbox table and indexes; existing tables require the migrations described above.
- For development, the playground or integration tests: the .NET 11 SDK selected by [global.json](../../global.json), .NET 10 targeting support to build the packages, and Docker running. See the [playground guide](../../playground/README.md).

## Contributing

See [CONTRIBUTING.md](../../CONTRIBUTING.md) to prepare the environment, run the Cake build and follow the testing and coverage conventions. Dependency versions are centralized in [Directory.Packages.props](../../Directory.Packages.props).

## License

Distributed under the **Apache License 2.0**. See [LICENSE](../../LICENSE) for the complete terms, including permissions, redistribution conditions, and warranty and liability limitations.
