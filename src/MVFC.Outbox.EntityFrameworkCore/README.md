# MVFC.Outbox.EntityFrameworkCore

> 🇧🇷 [Leia em Português](README.pt-BR.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.EntityFrameworkCore)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.EntityFrameworkCore)

[Main guide](../../README.md) · [Playground](../../playground/README.md)

Provides the shared EF Core model and storage adapter for the Outbox. Uses optimistic concurrency to detect conflicting updates.

Supports .NET 10 and .NET 11. Both targets use EF Core 10 for compatibility with the MongoDB EF Core provider.

```sh
dotnet add package MVFC.Outbox.EntityFrameworkCore
```

This provider implements `IOutboxExecutionPersistence`: manual dispatch and `ConsumerProducer` use the same execution and confirmation flow. `ProducerOnly` enqueues messages without starting the worker. Built-in registration is unchanged; see the [4.0.0 migration guide](../../README.md#upgrading-to-400) for renamed public types and custom providers.

## Configuration and usage

The examples use the application's services and variables: `services`, `configuration`, `connection`, `ct`, `order` and `topicId`. Register your `DbContext` once and map `AddOutbox()` in `OnModelCreating`.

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
        model.AddOutbox().ToTable("outbox");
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
| `MVFC.Outbox.PostgreSql` | `UseNpgsql(connection)` | `UsePostgreSql<TContext>(connection)` | `model.AddOutbox().ToTable("outbox")` |
| `MVFC.Outbox.MySql` | `UseMySQL(connection)` | `UseMySql<TContext>(connection)` | `model.AddOutbox().ToTable("outbox")` |
| `MVFC.Outbox.MongoDB.EntityFrameworkCore` | `UseMongoDB(connection, db)` | `UseMongoDBEntityFramework<TContext>(...)` | `model.AddOutbox().ToCollection("outbox")` |

## Transaction boundaries and concurrency

* **Atomic business writes:** provider overloads with your context type (`Use*<TContext>`) prepare `OutboxMessage` entities in the registered `DbContext`. `EnqueueAsync` returns `OutboxWriteState.Staged`.

  Call `SaveChangesAsync` and commit the transaction to save the business data and messages together.

* **Without a context type:** registering without `<TContext>` uses a separate Outbox-only `DbContext`. It cannot save business writes from another context in the same atomic operation.

* **Relay isolation:** worker operations (`ClaimAsync`, `CompleteAsync`, `FailAsync`) run in separate DI scopes. The `Version` field detects conflicting updates (optimistic concurrency), so competing workers cannot reserve or complete the same lease at the same time.

  State updates within each context remain sequential.

* **Existing databases:** `IOutboxSchemaInitializer` creates missing Outbox structures and indexes. It does not change other tables or add columns (`DestinationKind`, `ProjectId`, `AttributesJson`) to existing tables. Use EF Core migrations to update existing databases.

  Use `EnsureCreated` only for local demos.

## Requirements

- An application targeting .NET 10 or .NET 11.

- An EF Core DbContext with the Outbox model mapping and a compatible database provider. Commit business changes and Outbox records through the same context and transaction.

- For development, the playground and integration tests, use the .NET 11 SDK specified in [global.json](../../global.json).

  To build the packages, also install .NET 10 targeting support. Keep Docker running. See the [playground guide](../../playground/README.md).

## Contributing

See [CONTRIBUTING.md](../../CONTRIBUTING.md) to set up the environment, run the Cake build and follow the test and coverage conventions. Dependency versions are defined in [Directory.Packages.props](../../Directory.Packages.props).

## License

Distributed under the **Apache License 2.0**. See [LICENSE](../../LICENSE) for all terms: permissions, redistribution conditions, and limits on warranty and liability.
