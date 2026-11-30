# MVFC.Outbox.EntityFrameworkCore

[English](README.md) · [Guia principal](../../README.pt-BR.md) · [Playground](../../playground/README.pt-BR.md) · [Apache-2.0](../../LICENSE)

Modelo EF Core e adaptador compartilhado com concorrência otimista para armazenamento da Outbox.

Suporta .NET 10 e .NET 11. Ambos os alvos compartilham EF Core 10 para compatibilidade com o provedor MongoDB EF Core.

```sh
dotnet add package MVFC.Outbox.EntityFrameworkCore
```

## Configuração e uso

Os trechos usam os serviços e variáveis da aplicação: `services`, `configuration`, `connection`, `ct`, `order` e `topicId`. Registre seu `DbContext` uma vez, mapeie `AddOutbox()` em `OnModelCreating` e resolva `IOutboxPublisher` e o `DbContext` no mesmo escopo DI.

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

## Provedores EF Core suportados

Este pacote é a camada compartilhada; escolha um provedor concreto para registrar `IOutboxStore` e `IOutboxSchemaInitializer`:

| Pacote provedor | Configuração do contexto | Builder da Outbox | Mapeamento no modelo |
|---|---|---|---|
| `MVFC.Outbox.PostgreSql` | `UseNpgsql(connection)` | `UsePostgreSql<TContext>(connection)` | `model.AddOutbox().ToTable("outbox")` |
| `MVFC.Outbox.MySql` | `UseMySQL(connection)` | `UseMySql<TContext>(connection)` | `model.AddOutbox().ToTable("outbox")` |
| `MVFC.Outbox.MongoDB.EntityFrameworkCore` | `UseMongoDB(connection, db)` | `UseMongoDBEntityFramework<TContext>(...)` | `model.AddOutbox().ToCollection("outbox")` |

## Fronteiras de transação e concorrência

* **Escritas atômicas com o negócio:** os overloads genéricos (`Use*<TContext>`) adicionam as entidades `OutboxMessage` diretamente no seu `DbContext` registrado. `EnqueueAsync` retorna `OutboxWriteState.Staged`; somente `SaveChangesAsync` e o commit da transação confirmam a gravação.
* **Overloads não genéricos:** registrar sem `<TContext>` usa um `DbContext` exclusivo da Outbox e não torna atômica uma escrita feita em outro contexto de negócio.
* **Isolamento do relay:** as operações do worker (`ClaimAsync`, `CompleteAsync`, `FailAsync`) rodam em escopos DI separados e usam `Version` como token de concorrência otimista para impedir que dois workers reservem ou concluam o mesmo lease simultaneamente. Atualizações de estado no EF são sequenciais no contexto.
* **Bancos existentes:** `IOutboxSchemaInitializer` cria estruturas e índices ausentes sem alterar tabelas não relacionadas nem adicionar novas colunas (`DestinationKind`, `ProjectId`, `AttributesJson`) a tabelas já existentes. Use migrations do EF Core para evoluir bancos existentes (`EnsureCreated` serve apenas para demos locais).
