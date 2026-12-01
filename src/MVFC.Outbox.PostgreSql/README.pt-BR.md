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

Este provedor implementa `IOutboxExecutionPersistence`: processamento manual e `ConsumerProducer` usam o mesmo fluxo de execução e confirmação. `ProducerOnly` enfileira mensagens sem iniciar o worker. O registro integrado mantém a mesma configuração; veja a [migração para 4.0.0](../../README.pt-BR.md#atualização-para-400) para os novos nomes públicos e provedores personalizados.

## Configuração e uso

Os exemplos usam os serviços e as variáveis da aplicação: `services`, `configuration`, `connection`, `ct`, `order` e `topicId`. Registre seu `DbContext` com `UseNpgsql` e mapeie `model.AddOutbox()` em `OnModelCreating`.

Resolva `IOutboxPublisher` e `ApplicationDbContext` no mesmo escopo de injeção de dependência (DI).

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

* **Usando o contexto da aplicação:** `UsePostgreSql<ApplicationDbContext>(connection)` usa o `DbContext` e a transação da aplicação. `EnqueueAsync` retorna `Staged`; chame `SaveChangesAsync` e confirme a transação para gravar as mensagens.

  `UsePostgreSql(connection)`, sem o tipo do contexto, usa um contexto separado e exclusivo da Outbox. Ele não participa automaticamente da transação de outro contexto.

* **Retenção:** o worker `ConsumerProducer` remove registros processados em lotes limitados (`CleanupInterval`, `CleanupBatchSize`). O índice de expiração auxilia essas consultas.

## Inicialização de schema e bancos existentes

Crie o banco de dados antes de inicializar o schema da Outbox. Quando `AddOutbox(...UsePostgreSql...)` estiver configurado, resolva `IOutboxSchemaInitializer` diretamente.

Para inicializar o schema em uma etapa separada de deploy, sem configurar tópicos nem iniciar o worker, use `AddPostgreSqlOutboxSchema`:

```csharp
using MVFC.Outbox.Persistence;
using MVFC.Outbox.PostgreSql;
using MVFC.Outbox.PostgreSql.Extensions;

services.AddPostgreSqlOutboxSchema(connection);
await using var scope = provider.CreateAsyncScope();
await scope.ServiceProvider.GetRequiredService<IOutboxSchemaInitializer>().InitializeAsync(ct);
```

* `InitializeAsync` pode ser executado novamente com segurança (é idempotente). Ele cria a tabela `outbox` se necessário e adiciona os índices ausentes (`ix_outbox_dispatch`, `ix_outbox_aggregate`, `ix_outbox_lease`, `ix_outbox_expiration`) sem alterar outras tabelas.

  Execute uma vez por etapa de deploy com credenciais que permitam criar tabelas e índices (DDL).

* **Bancos existentes:** `InitializeAsync` não adiciona colunas em tabelas já criadas. Antes de implantar versões com `DestinationKind` (`Transport = 0`, `Handler = 1`), `ProjectId` e `AttributesJson`, aplique uma migration revisada ou o DDL equivalente na sua tabela Outbox:

```sql
ALTER TABLE outbox ADD COLUMN "DestinationKind" integer NOT NULL DEFAULT 0;
ALTER TABLE outbox ADD COLUMN "ProjectId" varchar(256) NULL;
ALTER TABLE outbox ADD COLUMN "AttributesJson" text NULL;
```

## Requisitos

- Aplicação destinada ao .NET 10 ou .NET 11.

- Acesso a uma base PostgreSQL e contexto EF Core configurado com Npgsql. A inicialização do schema exige permissão para criar a tabela e os índices da Outbox; tabelas existentes precisam das migrações descritas acima.

- Para desenvolver e executar o playground ou os testes de integração, use o SDK .NET 11 definido em [global.json](../../global.json).

  Para compilar os pacotes, também é necessário suporte ao target .NET 10. Mantenha o Docker em execução. Consulte o [guia do playground](../../playground/README.pt-BR.md).

## Contribuição

Consulte [CONTRIBUTING.md](../../CONTRIBUTING.md) para configurar o ambiente, executar o build com Cake e seguir os padrões de testes e cobertura. As versões das dependências ficam em [Directory.Packages.props](../../Directory.Packages.props).

## Licença

Distribuído sob a **Apache License 2.0**. Consulte as permissões, condições de redistribuição e limites de garantia e responsabilidade em [LICENSE](../../LICENSE).
