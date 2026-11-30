# MVFC.Outbox.EntityFrameworkCore

> 🇺🇸 [Read in English](README.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.EntityFrameworkCore)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.EntityFrameworkCore)

[Guia principal](../../README.pt-BR.md) · [Playground](../../playground/README.pt-BR.md)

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

## Requisitos

- Aplicação consumidora direcionada a .NET 10 ou .NET 11.
- DbContext do EF Core com o mapeamento da Outbox e um provedor de banco compatível. Confirme os dados de negócio e os registros da Outbox no mesmo contexto e transação.
- Para desenvolver, executar o playground ou os testes de integração: SDK .NET 11 conforme [global.json](../../global.json), suporte ao target .NET 10 para compilar os pacotes e Docker em execução. Consulte o [guia do playground](../../playground/README.pt-BR.md).

## Contribuição

Consulte [CONTRIBUTING.md](../../CONTRIBUTING.md) para preparar o ambiente, executar o build com Cake e seguir os padrões de testes e cobertura. As versões das dependências são centralizadas em [Directory.Packages.props](../../Directory.Packages.props).

## Licença

Distribuído sob a **Apache License 2.0**. O texto completo, incluindo permissões, condições de redistribuição e limitações de garantia e responsabilidade, está em [LICENSE](../../LICENSE).
