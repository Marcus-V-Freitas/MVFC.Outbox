# MVFC.Outbox.EntityFrameworkCore

> 🇺🇸 [Read in English](README.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.EntityFrameworkCore)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.EntityFrameworkCore)

[Guia principal](../../README.pt-BR.md) · [Playground](../../playground/README.pt-BR.md)

Fornece o modelo EF Core, a publicação transacional e as atualizações relacionais condicionais da Outbox. Também disponibiliza um adaptador com controle de versão para registros personalizados de persistência.

Suporta .NET 10 e .NET 11. Os dois targets usam EF Core 10 para manter a compatibilidade com o provedor MongoDB EF Core.

```sh
dotnet add package MVFC.Outbox.EntityFrameworkCore
```

`ProducerOnly` grava mensagens; `ConsumerProducer` também inicia o worker. O processamento manual usa o mesmo fluxo de confirmação (`IOutboxExecutionPersistence`). Para atualizar registros personalizados, veja a [migração para 4.0.0](../../README.pt-BR.md#atualização-para-400).

## Configuração e uso

Nos exemplos, estas variáveis pertencem à aplicação: `services`, `configuration`, `connection`, `ct`, `order` e `topicId`. Registre seu `DbContext` uma vez e mapeie `AddOutboxTable()` em `OnModelCreating`.

`AddOutboxTable()` mapeia a tabela `outbox` no PostgreSQL/MySQL. O MongoDB EF Core oferece `AddOutboxCollection()` para a coleção `outbox`. Ambos aceitam um nome personalizado; `AddOutboxTable()` também aceita `schema`. O `AddOutbox()` original continua disponível para mapeamento manual.

No PostgreSQL e no MySQL, o inicializador integrado usa a tabela padrão `outbox`. Se você mapear uma tabela ou um schema personalizado com `AddOutboxTable(...)`, use as migrations do EF da sua aplicação para criar essa tabela e seus índices.

Resolva `IOutboxPublisher` e o `DbContext` no mesmo escopo de injeção de dependência (DI).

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

## Provedores EF Core suportados

Este pacote fornece a camada compartilhada de persistência. Escolha um provedor de banco para registrar `IOutboxPersistence` e `IOutboxSchemaInitializer`:

| Pacote provedor | Configuração do contexto | Builder da Outbox | Mapeamento no modelo |
|---|---|---|---|
| `MVFC.Outbox.PostgreSql` | `UseNpgsql(connection)` | `UsePostgreSql<TContext>(connection)` | `model.AddOutboxTable()` |
| `MVFC.Outbox.MySql` | `UseMySQL(connection)` | `UseMySql<TContext>(connection)` | `model.AddOutboxTable()` |
| `MVFC.Outbox.MongoDB.EntityFrameworkCore` | `UseMongoDB(connection, db)` | `UseMongoDBEntityFramework<TContext>(...)` | `model.AddOutboxCollection()` |

## Fronteiras de transação e concorrência

* **Escritas atômicas com o negócio:** os overloads com o tipo do seu contexto (`Use*<TContext>`) preparam entidades `OutboxMessage` no `DbContext` registrado. `EnqueueAsync` retorna `OutboxWriteState.Staged`.

  Chame `SaveChangesAsync` e confirme a transação para gravar os dados de negócio e as mensagens juntos.

* **Sem informar o tipo do contexto:** registrar sem `<TContext>` usa um `DbContext` separado, exclusivo da Outbox. Ele não grava dados de negócio de outro contexto na mesma operação atômica.

* **Isolamento do relay:** as operações do worker (`ClaimAsync`, `CompleteAsync`, `FailAsync`) usam escopos DI separados. Os providers relacionais padrão reservam com `SKIP LOCKED` e atualizam o estado por token e validade do lease. O adaptador EF genérico detecta conflitos nas gravações rastreadas por `Version`. Cada transição bem-sucedida incrementa a versão.

  As atualizações de estado no EF continuam sequenciais dentro de cada contexto.

* **Bancos existentes:** `IOutboxSchemaInitializer` cria estruturas e índices ausentes da Outbox. Ele não altera outras tabelas nem adiciona colunas (`DestinationKind`, `ProjectId`, `Attributes`) a tabelas existentes. Use migrations do EF Core para atualizar esses bancos.

  Use `EnsureCreated` apenas em demonstrações locais.

## Operações relacionais do worker

| Implementação | Uso |
|---|---|
| `RelationalOutboxPersistence<TContext>` | Compartilha as atualizações condicionais de PostgreSQL e MySQL, sem rastrear entidades. Cada provider reserva mensagens com suas próprias operações atômicas. |
| `EntityFrameworkOutboxPersistence<TContext>` | Adaptador com gravações rastreadas e controle de versão, disponível para registros personalizados e mapeamentos MongoDB próprios. |

A seleção é automática nos providers integrados. Filtros globais ou conversores próprios mantêm a aquisição EF com controle de versão no escopo do worker. A publicação continua usando o contexto da aplicação; todos os providers usam o mesmo dispatcher e fluxo de confirmação.

Antes de iniciar os workers, aplique o schema ou a migration para incluir `ix_outbox_ready` e `ix_outbox_retry`. Eles atendem às duas ordenações de status, prioridade, antiguidade e ID. Os índices anteriores são mantidos.

O modelo 6.0.0 usa `EventType`, `Attributes`, `RetryCount`, `Error` e o novo campo anulável `ClaimedAtUtc`. Adapte migrations e mapeamentos próprios antes de atualizar. Veja a [migração de campos](../../README.pt-BR.md#atualização-para-600); o inicializador não altera colunas existentes.

## Requisitos

- Aplicação destinada ao .NET 10 ou .NET 11.

- DbContext do EF Core com o mapeamento da Outbox e um provedor de banco compatível. Confirme os dados de negócio e os registros da Outbox no mesmo contexto e transação.

- Para desenvolvimento, use o SDK .NET 11 de [global.json](../../global.json) e suporte ao target .NET 10. Playground e testes de integração também exigem Docker em execução. Veja o [guia do playground](../../playground/README.pt-BR.md).

## Contribuição

Veja o ambiente, build com Cake e padrões de testes e cobertura em [CONTRIBUTING.md](../../CONTRIBUTING.md). As dependências estão em [Directory.Packages.props](../../Directory.Packages.props).

## Licença

Distribuído sob a **Apache License 2.0**. Consulte as permissões, condições de redistribuição e limites de garantia e responsabilidade em [LICENSE](../../LICENSE).
