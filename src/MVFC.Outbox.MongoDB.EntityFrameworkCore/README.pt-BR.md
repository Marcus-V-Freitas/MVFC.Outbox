# MVFC.Outbox.MongoDB.EntityFrameworkCore

[English](README.md) · [Guia principal](../../README.pt-BR.md) · [Playground](../../playground/README.pt-BR.md) · [Apache-2.0](../../LICENSE)

CRUD MongoDB da Outbox pelo EF Core, usando o driver nativo do MongoDB para provisionar schema e índices.

Suporta .NET 10 e .NET 11. Ambos os alvos compartilham EF Core 10 para acompanhar a linha do provedor MongoDB EF Core.

```sh
dotnet add package MVFC.Outbox.MongoDB.EntityFrameworkCore
```

## Configuração e uso

Os trechos usam os serviços e variáveis da aplicação: `services`, `configuration`, `connection`, `ct`, `order` e `topicId`. Registre seu `DbContext` com `UseMongoDB`, mapeie `model.AddOutbox().ToCollection("outbox")` em `OnModelCreating` e alinhe `ConnectionString`, `DatabaseName` e `CollectionName` entre `UseMongoDB` e `UseMongoDBEntityFramework`.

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

// Mesmo ApplicationDbContext do escopo usado pelo publisher:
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

* **Runtime e transações:** o CRUD usa o adaptador EF Core compartilhado (com concorrência otimista em `Version`); `EnqueueAsync` retorna `Staged` e exige `SaveChangesAsync`/commit. Transações no MongoDB requerem **replica set ou cluster sharded**.
* **Overload não genérico:** `UseMongoDBEntityFramework(mongo => ...)` usa um `DbContext` exclusivo da Outbox e não compartilha transações com outro contexto de negócio.

## Inicialização dedicada dos índices e coleções existentes

Quando `AddOutbox(...UseMongoDBEntityFramework...)` estiver configurado, resolva `IOutboxSchemaInitializer` diretamente. Para uma etapa dedicada sem tópicos nem worker, use `AddMongoDBEntityFrameworkOutboxSchema`:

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

* `InitializeAsync` usa o driver nativo do MongoDB para criar a coleção da Outbox e os índices (incluindo o índice TTL em `ExpiresAtUtc` com `expireAfterSeconds: 0`); gerencie coleções de negócio separadamente.
* Documentos sem `ProjectId` ou `AttributesJson` continuam legíveis. Para documentos gravados antes de `DestinationKind` (`Transport = 0`, `Handler = 1`), atualize-os antes do deploy:

```javascript
db.outbox.updateMany(
  { DestinationKind: { $exists: false } },
  { $set: { DestinationKind: 0 } }
);
```
