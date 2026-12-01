# MVFC.Outbox.EntityFrameworkCore

> 🇺🇸 [Read in English](README.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.EntityFrameworkCore)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.EntityFrameworkCore)

[Guia principal](../../README.pt-BR.md) · [Playground](../../playground/README.pt-BR.md)

Fornece o modelo EF Core e o adaptador compartilhado de persistência da Outbox. Usa concorrência otimista para detectar atualizações conflitantes.

Suporta .NET 10 e .NET 11. Os dois targets usam EF Core 10 para manter a compatibilidade com o provedor MongoDB EF Core.

```sh
dotnet add package MVFC.Outbox.EntityFrameworkCore
```

Este provedor implementa `IOutboxExecutionPersistence`: processamento manual e `ConsumerProducer` usam o mesmo fluxo de execução e confirmação. `ProducerOnly` enfileira mensagens sem iniciar o worker. O registro integrado mantém a mesma configuração; veja a [migração para 4.0.0](../../README.pt-BR.md#atualização-para-400) para os novos nomes públicos e provedores personalizados.

## Configuração e uso

Os exemplos usam os serviços e as variáveis da aplicação: `services`, `configuration`, `connection`, `ct`, `order` e `topicId`. Registre seu `DbContext` uma vez e mapeie `AddOutbox()` em `OnModelCreating`.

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

Este pacote fornece a camada compartilhada de persistência. Escolha um provedor de banco para registrar `IOutboxPersistence` e `IOutboxSchemaInitializer`:

| Pacote provedor | Configuração do contexto | Builder da Outbox | Mapeamento no modelo |
|---|---|---|---|
| `MVFC.Outbox.PostgreSql` | `UseNpgsql(connection)` | `UsePostgreSql<TContext>(connection)` | `model.AddOutbox().ToTable("outbox")` |
| `MVFC.Outbox.MySql` | `UseMySQL(connection)` | `UseMySql<TContext>(connection)` | `model.AddOutbox().ToTable("outbox")` |
| `MVFC.Outbox.MongoDB.EntityFrameworkCore` | `UseMongoDB(connection, db)` | `UseMongoDBEntityFramework<TContext>(...)` | `model.AddOutbox().ToCollection("outbox")` |

## Fronteiras de transação e concorrência

* **Escritas atômicas com o negócio:** os overloads com o tipo do seu contexto (`Use*<TContext>`) preparam entidades `OutboxMessage` no `DbContext` registrado. `EnqueueAsync` retorna `OutboxWriteState.Staged`.

  Chame `SaveChangesAsync` e confirme a transação para gravar os dados de negócio e as mensagens juntos.

* **Sem informar o tipo do contexto:** registrar sem `<TContext>` usa um `DbContext` separado, exclusivo da Outbox. Ele não grava dados de negócio de outro contexto na mesma operação atômica.

* **Isolamento do relay:** as operações do worker (`ClaimAsync`, `CompleteAsync`, `FailAsync`) usam escopos DI separados. O campo `Version` detecta atualizações conflitantes (concorrência otimista), impedindo que dois workers reservem ou concluam o mesmo lease ao mesmo tempo.

  As atualizações de estado no EF continuam sequenciais dentro de cada contexto.

* **Bancos existentes:** `IOutboxSchemaInitializer` cria estruturas e índices ausentes da Outbox. Ele não altera outras tabelas nem adiciona colunas (`DestinationKind`, `ProjectId`, `AttributesJson`) a tabelas existentes. Use migrations do EF Core para atualizar esses bancos.

  Use `EnsureCreated` apenas em demonstrações locais.

## Requisitos

- Aplicação destinada ao .NET 10 ou .NET 11.

- DbContext do EF Core com o mapeamento da Outbox e um provedor de banco compatível. Confirme os dados de negócio e os registros da Outbox no mesmo contexto e transação.

- Para desenvolver e executar o playground ou os testes de integração, use o SDK .NET 11 definido em [global.json](../../global.json).

  Para compilar os pacotes, também é necessário suporte ao target .NET 10. Mantenha o Docker em execução. Consulte o [guia do playground](../../playground/README.pt-BR.md).

## Contribuição

Consulte [CONTRIBUTING.md](../../CONTRIBUTING.md) para configurar o ambiente, executar o build com Cake e seguir os padrões de testes e cobertura. As versões das dependências ficam em [Directory.Packages.props](../../Directory.Packages.props).

## Licença

Distribuído sob a **Apache License 2.0**. Consulte as permissões, condições de redistribuição e limites de garantia e responsabilidade em [LICENSE](../../LICENSE).
