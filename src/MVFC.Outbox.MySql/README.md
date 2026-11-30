# MVFC.Outbox.MySql

[Português](README.pt-BR.md) · [Main guide](../../README.md) · [Playground](../../playground/README.md) · [Apache-2.0](../../LICENSE)

MySQL Outbox provider using Oracle's MySQL EF Core integration (`MySql.EntityFrameworkCore`).

Supports .NET 10 and .NET 11.

```sh
dotnet add package MVFC.Outbox.MySql
```

## Configuration and usage

Snippets use application services and variables: `services`, `configuration`, `connection`, `ct`, `order` and `topicId`. Register your `DbContext` with `UseMySQL`, map `model.AddOutbox()` in `OnModelCreating`, and resolve `IOutboxPublisher` and `ApplicationDbContext` in the same DI scope.

```csharp
using Microsoft.Extensions.DependencyInjection;
using Microsoft.EntityFrameworkCore;
using MVFC.Outbox.DependencyInjection;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Publishing;
using MVFC.Outbox.MySql;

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

* **Generic vs non-generic overload:** `UseMySql<ApplicationDbContext>(connection)` shares your application's `DbContext` and transaction (`EnqueueAsync` returns `Staged` and requires `SaveChangesAsync`/commit). The non-generic `UseMySql(connection)` uses an isolated Outbox-only context.
* **Retention:** processed records use bounded worker cleanup (`CleanupInterval`, `CleanupBatchSize`) rather than native TTL.

## Schema initialization and existing databases

The database must already exist. When `AddOutbox(...UseMySql...)` is registered, resolve `IOutboxSchemaInitializer` directly. For a dedicated deployment step without topics or a worker, use `AddMySqlOutboxSchema`:

```csharp
using MVFC.Outbox.MySql;
using MVFC.Outbox.Persistence;

services.AddMySqlOutboxSchema(connection);
await using var scope = provider.CreateAsyncScope();
await scope.ServiceProvider.GetRequiredService<IOutboxSchemaInitializer>().InitializeAsync(ct);
```

* `InitializeAsync` is idempotent, creates the `outbox` table if missing, and repairs missing indexes (`ix_outbox_dispatch`, `ix_outbox_aggregate`, `ix_outbox_lease`, `ix_outbox_expiration`) without modifying unrelated tables. Run it once per deployment step using a DDL-capable identity.
* **Existing databases:** `InitializeAsync` does not add columns to an existing table. Before deploying versions with `DestinationKind` (`Transport = 0`, `Handler = 1`), `ProjectId` and `AttributesJson`, apply a reviewed EF migration or equivalent DDL (only when columns are missing):

```sql
ALTER TABLE outbox
    ADD COLUMN DestinationKind int NOT NULL DEFAULT 0,
    ADD COLUMN ProjectId varchar(256) NULL,
    ADD COLUMN AttributesJson longtext NULL;
```
