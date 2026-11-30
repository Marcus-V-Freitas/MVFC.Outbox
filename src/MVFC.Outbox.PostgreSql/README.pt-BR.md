# MVFC.Outbox.PostgreSql

> 🇺🇸 [Read in English](README.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.PostgreSql)](https://www.nuget.org/packages/MVFC.Outbox.PostgreSql)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.PostgreSql)](https://www.nuget.org/packages/MVFC.Outbox.PostgreSql)

[Guia principal](../../README.pt-BR.md) · [Playground](../../playground/README.pt-BR.md)

Provedor PostgreSQL da Outbox com EF Core e Npgsql.

Suporta .NET 10 e .NET 11.

```sh
dotnet add package MVFC.Outbox.PostgreSql
```

## Configuração e uso

Os trechos usam os serviços e variáveis da aplicação: `services`, `configuration`, `connection`, `ct`, `order` e `topicId`. Registre seu `DbContext` com `UseNpgsql`, mapeie `model.AddOutbox()` em `OnModelCreating` e resolva `IOutboxPublisher` e `ApplicationDbContext` no mesmo escopo DI.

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

* **Overload genérico vs não genérico:** `UsePostgreSql<ApplicationDbContext>(connection)` compartilha o `DbContext` e a transação da aplicação (`EnqueueAsync` retorna `Staged` e persiste no `SaveChangesAsync`/commit). O overload sem tipo (`UsePostgreSql(connection)`) usa um contexto exclusivo da Outbox e não participa automaticamente de outro contexto.
* **Retenção:** registros processados são excluídos pelo worker `ConsumerProducer` em lotes limitados (`CleanupInterval`, `CleanupBatchSize`), apoiados pelo índice de expiração.

## Inicialização de schema e bancos existentes

O banco de dados precisa já existir. Quando `AddOutbox(...UsePostgreSql...)` estiver configurado, resolva `IOutboxSchemaInitializer` diretamente. Para uma etapa dedicada de deploy sem tópicos nem worker, use `AddPostgreSqlOutboxSchema`:

```csharp
using MVFC.Outbox.PostgreSql;
using MVFC.Outbox.Persistence;

services.AddPostgreSqlOutboxSchema(connection);
await using var scope = provider.CreateAsyncScope();
await scope.ServiceProvider.GetRequiredService<IOutboxSchemaInitializer>().InitializeAsync(ct);
```

* `InitializeAsync` é idempotente, cria a tabela `outbox` se ela não existir e repara índices ausentes (`ix_outbox_dispatch`, `ix_outbox_aggregate`, `ix_outbox_lease`, `ix_outbox_expiration`) sem alterar tabelas não relacionadas. Execute uma vez por etapa de deploy com credencial DDL.
* **Bancos existentes:** `InitializeAsync` não adiciona colunas em tabelas já criadas. Antes de implantar versões com `DestinationKind` (`Transport = 0`, `Handler = 1`), `ProjectId` e `AttributesJson`, aplique uma migration revisada ou o DDL equivalente na sua tabela Outbox:

```sql
ALTER TABLE outbox ADD COLUMN "DestinationKind" integer NOT NULL DEFAULT 0;
ALTER TABLE outbox ADD COLUMN "ProjectId" varchar(256) NULL;
ALTER TABLE outbox ADD COLUMN "AttributesJson" text NULL;
```

## Requisitos

- Aplicação consumidora direcionada a .NET 10 ou .NET 11.
- Acesso a uma base PostgreSQL e contexto EF Core configurado com Npgsql. A inicialização do schema exige permissão para criar a tabela e os índices da Outbox; tabelas existentes precisam das migrações descritas acima.
- Para desenvolver, executar o playground ou os testes de integração: SDK .NET 11 conforme [global.json](../../global.json), suporte ao target .NET 10 para compilar os pacotes e Docker em execução. Consulte o [guia do playground](../../playground/README.pt-BR.md).

## Contribuição

Consulte [CONTRIBUTING.md](../../CONTRIBUTING.md) para preparar o ambiente, executar o build com Cake e seguir os padrões de testes e cobertura. As versões das dependências são centralizadas em [Directory.Packages.props](../../Directory.Packages.props).

## Licença

Distribuído sob a **Apache License 2.0**. O texto completo, incluindo permissões, condições de redistribuição e limitações de garantia e responsabilidade, está em [LICENSE](../../LICENSE).
