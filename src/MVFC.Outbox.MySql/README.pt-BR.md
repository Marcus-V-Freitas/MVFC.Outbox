# MVFC.Outbox.MySql

[English](README.md) · [Guia principal](../../README.pt-BR.md) · [Playground](../../playground/README.pt-BR.md) · [Apache-2.0](../../LICENSE)

Provedor MySQL da Outbox com a integração EF Core da Oracle (`MySql.EntityFrameworkCore`).

Suporta .NET 10 e .NET 11.

```sh
dotnet add package MVFC.Outbox.MySql
```

## Configuração e uso

Os trechos usam os serviços e variáveis da aplicação: `services`, `configuration`, `connection`, `ct`, `order` e `topicId`. Registre seu `DbContext` com `UseMySQL`, mapeie `model.AddOutbox()` em `OnModelCreating` e resolva `IOutboxPublisher` e `ApplicationDbContext` no mesmo escopo DI.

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

// Mesmo ApplicationDbContext do escopo usado pelo publisher:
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

* **Overload genérico vs não genérico:** `UseMySql<ApplicationDbContext>(connection)` compartilha o `DbContext` e a transação da aplicação (`EnqueueAsync` retorna `Staged` e exige `SaveChangesAsync`/commit). O overload sem tipo (`UseMySql(connection)`) usa um contexto exclusivo da Outbox.
* **Retenção:** registros processados são removidos por limpeza limitada em lote no worker (`CleanupInterval`, `CleanupBatchSize`), não por TTL nativo.

## Inicialização de schema e bancos existentes

O banco de dados precisa já existir. Quando `AddOutbox(...UseMySql...)` estiver configurado, resolva `IOutboxSchemaInitializer` diretamente. Para uma etapa dedicada de deploy sem tópicos nem worker, use `AddMySqlOutboxSchema`:

```csharp
using MVFC.Outbox.MySql;
using MVFC.Outbox.Persistence;

services.AddMySqlOutboxSchema(connection);
await using var scope = provider.CreateAsyncScope();
await scope.ServiceProvider.GetRequiredService<IOutboxSchemaInitializer>().InitializeAsync(ct);
```

* `InitializeAsync` é idempotente, cria a tabela `outbox` se ela não existir e repara índices ausentes (`ix_outbox_dispatch`, `ix_outbox_aggregate`, `ix_outbox_lease`, `ix_outbox_expiration`) sem alterar tabelas não relacionadas. Execute uma vez por etapa de deploy com credencial DDL.
* **Bancos existentes:** `InitializeAsync` não adiciona colunas em tabelas já criadas. Antes de implantar versões com `DestinationKind` (`Transport = 0`, `Handler = 1`), `ProjectId` e `AttributesJson`, aplique uma migration revisada ou o DDL equivalente (apenas para colunas ausentes):

```sql
ALTER TABLE outbox
    ADD COLUMN DestinationKind int NOT NULL DEFAULT 0,
    ADD COLUMN ProjectId varchar(256) NULL,
    ADD COLUMN AttributesJson longtext NULL;
```
