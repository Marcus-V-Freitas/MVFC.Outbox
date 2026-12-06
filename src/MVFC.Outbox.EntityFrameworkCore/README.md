# MVFC.Outbox.EntityFrameworkCore

> 🇧🇷 [Leia em Português](README.pt-BR.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.EntityFrameworkCore)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.EntityFrameworkCore)

[Main guide](../../README.md) · [Playground](../../playground/README.md)

Provides the shared EF Core model, transactional staging and conditional relational updates for the Outbox. Also provides a versioned adapter for custom persistence registrations.

Supports .NET 10 and .NET 11. Both targets use EF Core 10 for compatibility with the MongoDB EF Core provider.

```sh
dotnet add package MVFC.Outbox.EntityFrameworkCore
```

`ProducerOnly` saves messages; `ConsumerProducer` also starts the worker. Manual dispatch uses the same confirmation flow (`IOutboxExecutionPersistence`). For custom registration updates, see the [4.0.0 migration guide](../../README.md#upgrading-to-400).

## Configuration and usage

These example variables come from your application: `services`, `configuration`, `connection`, `ct`, `order` and `topicId`. Register your `DbContext` once and map `AddOutboxTable()` in `OnModelCreating`.

`AddOutboxTable()` maps the `outbox` table for PostgreSQL/MySQL. MongoDB EF Core provides `AddOutboxCollection()` for the `outbox` collection. Both accept a custom name; `AddOutboxTable()` also accepts `schema`. The original `AddOutbox()` remains available for manual mapping.

In PostgreSQL and MySQL, the built-in schema initializer targets the default `outbox` table. If you map a custom table or schema with `AddOutboxTable(...)`, use your application's EF migrations to create that table and its indexes.

Resolve `IOutboxPublisher` and your `DbContext` in the same dependency injection (DI) scope.

```csharp
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.EntityFrameworkCore.Extensions;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Publishing;
using Microsoft.EntityFrameworkCore;

public sealed class ApplicationDbContext(DbContextOptions<ApplicationDbContext> options)
    : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();

    protected override void OnModelCreating(ModelBuilder model)
    {
        model.Entity<Order>().HasKey(order => order.Id);
        model.AddOutboxTable();
    }
}

public sealed record Order(Guid Id, decimal Total);

public sealed class OrderService(ApplicationDbContext database, IOutboxPublisher publisher)
{
    public async Task CreateAsync(Order order, Guid topicId, CancellationToken ct)
    {
        await using var transaction = await database.Database.BeginTransactionAsync(ct);
        database.Orders.Add(order);
        await publisher.For(order).To(topicId).EnqueueAsync(ct);
        await database.SaveChangesAsync(ct);
        await transaction.CommitAsync(ct);
    }
}
```

## Supported EF Core providers

This package provides the shared storage layer. Choose a database provider to register `IOutboxPersistence` and `IOutboxSchemaInitializer`:

| Provider package | Context configuration | Outbox builder | Model mapping |
|---|---|---|---|
| `MVFC.Outbox.PostgreSql` | `UseNpgsql(connection)` | `UsePostgreSql<TContext>(connection)` | `model.AddOutboxTable()` |
| `MVFC.Outbox.MySql` | `UseMySQL(connection)` | `UseMySql<TContext>(connection)` | `model.AddOutboxTable()` |
| `MVFC.Outbox.MongoDB.EntityFrameworkCore` | `UseMongoDB(connection, db)` | `UseMongoDBEntityFramework<TContext>(...)` | `model.AddOutboxCollection()` |

## Transaction boundaries and concurrency

* **Atomic business writes:** provider overloads with your context type (`Use*<TContext>`) prepare `OutboxMessage` entities in the registered `DbContext`. `EnqueueAsync` returns `OutboxWriteState.Staged`.

  Call `SaveChangesAsync` and commit the transaction to save the business data and messages together.

* **Without a context type:** registering without `<TContext>` uses a separate Outbox-only `DbContext`. It cannot save business writes from another context in the same atomic operation.

* **Relay isolation:** worker operations (`ClaimAsync`, `CompleteAsync`, `FailAsync`) run in separate DI scopes. Built-in relational providers reserve with `SKIP LOCKED` and update state conditionally by token and lease validity. The generic EF adapter detects conflicting tracked updates through `Version`. Every successful transition increments the version.

  State updates within each context remain sequential.

* **Existing databases:** `IOutboxSchemaInitializer` creates missing Outbox structures and indexes. It does not change other tables or add columns (`DestinationKind`, `ProjectId`, `Attributes`) to existing tables. Use EF Core migrations to update existing databases.

  Use `EnsureCreated` only for local demos.

## Relational worker operations

| Implementation | Use |
|---|---|
| `RelationalOutboxPersistence<TContext>` | Shares conditional PostgreSQL and MySQL updates without entity tracking. Each provider reserves messages with its own atomic operations. |
| `EntityFrameworkOutboxPersistence<TContext>` | Adapter with tracked, versioned saves, available for custom registrations and custom MongoDB mappings. |

Built-in providers select automatically. Global filters or custom converters retain versioned EF acquisition in the worker's scope. Publication still uses the application's context; all providers share one dispatcher and confirmation flow.

Before starting workers, apply schema initialization or migrations to include `ix_outbox_ready` and `ix_outbox_retry`. They support the two orderings by status, priority, age and ID. Existing indexes remain in place.

The 6.0.0 model uses `EventType`, `Attributes`, `RetryCount`, `Error` and the new nullable `ClaimedAtUtc` field. Update custom migrations and mappings before upgrading. See the [field migration](../../README.md#upgrading-to-600); initialization does not alter existing columns.

## Requirements

- An application targeting .NET 10 or .NET 11.

- An EF Core DbContext with the Outbox model mapping and a compatible database provider. Commit business changes and Outbox records through the same context and transaction.

- For development, use the .NET 11 SDK in [global.json](../../global.json) and .NET 10 targeting support. The playground and integration tests also require Docker. See the [playground guide](../../playground/README.md).

## Contributing

See [CONTRIBUTING.md](../../CONTRIBUTING.md) for setup, Cake builds, tests and coverage conventions. Dependencies are listed in [Directory.Packages.props](../../Directory.Packages.props).

## License

Distributed under the **Apache License 2.0**. See [LICENSE](../../LICENSE) for all terms: permissions, redistribution conditions, and limits on warranty and liability.
