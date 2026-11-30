# MVFC.Outbox.EntityFrameworkCore

> 🇧🇷 [Leia em Português](README.pt-BR.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.EntityFrameworkCore)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.EntityFrameworkCore)

[Main guide](../../README.md) · [Playground](../../playground/README.md)

Shared EF Core model and optimistic concurrency adapter for Outbox storage.

Supports .NET 10 and .NET 11. Both framework targets share EF Core 10 to align with the MongoDB EF Core provider line.

```sh
dotnet add package MVFC.Outbox.EntityFrameworkCore
```

## Configuration and usage

Snippets use application services and variables: `services`, `configuration`, `connection`, `ct`, `order` and `topicId`. Register your `DbContext` once, map `AddOutbox()` in `OnModelCreating`, and resolve `IOutboxPublisher` and your `DbContext` in the same DI scope.

```csharp
using Microsoft.EntityFrameworkCore;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Publishing;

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

This package is the shared storage layer; pick one concrete provider to register `IOutboxStore` and `IOutboxSchemaInitializer`:

| Provider package | Context configuration | Outbox builder | Model mapping |
|---|---|---|---|
| `MVFC.Outbox.PostgreSql` | `UseNpgsql(connection)` | `UsePostgreSql<TContext>(connection)` | `model.AddOutbox().ToTable("outbox")` |
| `MVFC.Outbox.MySql` | `UseMySQL(connection)` | `UseMySql<TContext>(connection)` | `model.AddOutbox().ToTable("outbox")` |
| `MVFC.Outbox.MongoDB.EntityFrameworkCore` | `UseMongoDB(connection, db)` | `UseMongoDBEntityFramework<TContext>(...)` | `model.AddOutbox().ToCollection("outbox")` |

## Transaction boundaries and concurrency

* **Atomic business writes:** generic provider overloads (`Use*<TContext>`) stage `OutboxMessage` entities directly into your registered `DbContext`. `EnqueueAsync` returns `OutboxWriteState.Staged`; only `SaveChangesAsync` and committing the transaction persist the work.
* **Non-generic overloads:** registering without `<TContext>` uses a separate Outbox-only `DbContext` and cannot make writes in a separate business context atomic.
* **Relay isolation:** worker relay operations (`ClaimAsync`, `CompleteAsync`, `FailAsync`) run in separate DI scopes and use `Version` as an optimistic concurrency token so competing workers cannot claim or complete the same lease simultaneously. State updates remain sequential per context.
* **Existing databases:** `IOutboxSchemaInitializer` creates missing Outbox structures/indexes without altering unrelated tables or adding new columns (`DestinationKind`, `ProjectId`, `AttributesJson`) to existing tables. Use EF Core migrations for existing databases (`EnsureCreated` is only for local demos).

## Requirements

- A consumer application targeting .NET 10 or .NET 11.
- An EF Core DbContext with the Outbox model mapping and a compatible database provider. Commit business changes and Outbox records through the same context and transaction.
- For development, the playground or integration tests: the .NET 11 SDK selected by [global.json](../../global.json), .NET 10 targeting support to build the packages, and Docker running. See the [playground guide](../../playground/README.md).

## Contributing

See [CONTRIBUTING.md](../../CONTRIBUTING.md) to prepare the environment, run the Cake build and follow the testing and coverage conventions. Dependency versions are centralized in [Directory.Packages.props](../../Directory.Packages.props).

## License

Distributed under the **Apache License 2.0**. See [LICENSE](../../LICENSE) for the complete terms, including permissions, redistribution conditions, and warranty and liability limitations.
