# MVFC.Outbox.MySql

> 🇺🇸 [Read in English](README.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.MySql)](https://www.nuget.org/packages/MVFC.Outbox.MySql)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.MySql)](https://www.nuget.org/packages/MVFC.Outbox.MySql)

[Guia principal](../../README.pt-BR.md) · [Playground](../../playground/README.pt-BR.md)

Provedor MySQL da Outbox com a integração EF Core da Oracle (`MySql.EntityFrameworkCore`).

Suporta .NET 10 e .NET 11.

```sh
dotnet add package MVFC.Outbox.MySql
```

`ProducerOnly` grava mensagens; `ConsumerProducer` também inicia o worker. O processamento manual usa o mesmo fluxo de confirmação (`IOutboxExecutionPersistence`). Para atualizar registros personalizados, veja a [migração para 4.0.0](../../README.pt-BR.md#atualização-para-400).

## Configuração e uso

Nos exemplos, estas variáveis pertencem à aplicação: `services`, `configuration`, `connection`, `ct`, `order` e `topicId`. Registre seu `DbContext` com `UseMySQL` e mapeie `model.AddOutboxTable()` em `OnModelCreating`.

Resolva `IOutboxPublisher` e `ApplicationDbContext` no mesmo escopo de injeção de dependência (DI).

```csharp
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.EntityFrameworkCore.Extensions;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.MySql;
using MVFC.Outbox.MySql.Extensions;
using MVFC.Outbox.Publishing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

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
        model.AddOutboxTable();
    }
}

public sealed record Order(Guid Id, decimal Total);
```

* **Usando o contexto da aplicação:** `UseMySql<ApplicationDbContext>(connection)` usa o `DbContext` e a transação da aplicação. `EnqueueAsync` retorna `Staged`; chame `SaveChangesAsync` e confirme a transação para gravar as mensagens.

  `UseMySql(connection)`, sem o tipo do contexto, usa um contexto separado e exclusivo da Outbox.

* **Retenção:** o worker remove registros processados em lotes limitados (`Advanced.CleanupInterval`, `Advanced.CleanupBatchSize`). O MySQL não usa TTL nativo para essa limpeza.

## Inicialização de schema e bancos existentes

Crie o banco de dados antes de inicializar o schema da Outbox. Quando `AddOutbox(...UseMySql...)` estiver configurado, resolva `IOutboxSchemaInitializer` diretamente.

Para inicializar o schema em uma etapa separada de deploy, sem configurar tópicos nem iniciar o worker, use `AddMySqlOutboxSchema`:

```csharp
using MVFC.Outbox.MySql;
using MVFC.Outbox.MySql.Extensions;
using MVFC.Outbox.Persistence;

services.AddMySqlOutboxSchema(connection);
await using var scope = provider.CreateAsyncScope();
await scope.ServiceProvider.GetRequiredService<IOutboxSchemaInitializer>().InitializeAsync(ct);
```

* `InitializeAsync` pode ser executado novamente com segurança (é idempotente). Ele cria a tabela `outbox` se necessário e adiciona os índices ausentes (`ix_outbox_dispatch`, `ix_outbox_ready`, `ix_outbox_retry`, `ix_outbox_aggregate`, `ix_outbox_lease`, `ix_outbox_expiration`) sem alterar outras tabelas.

  Execute uma vez por etapa de deploy com credenciais que permitam criar tabelas e índices (DDL).

* **Bases anteriores às colunas de metadados:** apenas se ainda faltarem `DestinationKind`, `ProjectId` ou `AttributesJson`, adicione as colunas ausentes abaixo. Depois execute a migração 6.0.0. Para uma base 5.x completa, use diretamente a migração 6.0.0.

```sql
ALTER TABLE outbox
    ADD COLUMN DestinationKind int NOT NULL DEFAULT 0,
    ADD COLUMN ProjectId varchar(256) NULL,
    ADD COLUMN AttributesJson longtext NULL;
```

## Operações do worker no banco

- **Reserva:** seleciona com `FOR UPDATE SKIP LOCKED`, grava os leases e confirma uma transação curta em `READ COMMITTED`, antes da entrega. Exige MySQL 8.0+, InnoDB e replicação baseada em linhas; `SKIP LOCKED` não é seguro com replicação por instrução.
- **Atualizações:** renovação, conclusão e falha exigem ID, token atual e lease válido; cada sucesso incrementa `Version`. Essas atualizações e a reserva padrão não chamam `SaveChanges` nem gravam entidades pendentes da aplicação.
- **Modelo EF:** tabela e colunas seguem seu mapeamento. Filtros globais ou conversores próprios usam aquisição EF com gravação rastreada, no escopo separado do worker. As demais transições continuam condicionais; a seleção é automática.
- **Concorrência:** linhas bloqueadas são puladas. Prioridade e antiguidade ordenam as disponíveis, sem garantir a ordem de conclusão.

Execute a inicialização de schema para adicionar `ix_outbox_ready` e `ix_outbox_retry`; use suas migrations ao personalizar a tabela. A aplicação controla sua transação e seu nível de isolamento.

## Atualização para 6.0.0

Pare produtores, workers e escritas administrativas; faça backup antes de migrar. O script abaixo parte do schema padrão 5.x. Use sua migration para tabelas, schemas ou campos físicos personalizados. Recompile os consumidores com `EventType`, `Attributes`, `RetryCount` e `Error`. Veja o [contrato e o rollback](../../README.pt-BR.md#atualização-para-600).

```sql
ALTER TABLE outbox
    RENAME COLUMN `TopicId` TO `EventType`,
    RENAME COLUMN `AttributesJson` TO `Attributes`,
    RENAME COLUMN `Attempts` TO `RetryCount`,
    RENAME COLUMN `LastErrorCode` TO `Error`,
    ADD COLUMN `ClaimedAtUtc` datetime(6) NULL;
```

Execute uma vez sobre a tabela 5.x, antes de iniciar a versão 6. O inicializador cria tabelas novas, mas não aplica esta migração a tabelas existentes. `ClaimedAtUtc` fica nulo nos registros antigos; o próximo claim o preenche. Os índices existentes são mantidos.

## Requisitos

- Aplicação destinada ao .NET 10 ou .NET 11.

- Acesso a uma base MySQL com tabelas transacionais e contexto EF Core configurado com o provedor MySQL. A inicialização do schema exige permissão para criar a tabela e os índices da Outbox.

- Para desenvolvimento, use o SDK .NET 11 de [global.json](../../global.json) e suporte ao target .NET 10. Playground e testes de integração também exigem Docker em execução. Veja o [guia do playground](../../playground/README.pt-BR.md).

## Contribuição

Veja o ambiente, build com Cake e padrões de testes e cobertura em [CONTRIBUTING.md](../../CONTRIBUTING.md). As dependências estão em [Directory.Packages.props](../../Directory.Packages.props).

## Licença

Distribuído sob a **Apache License 2.0**. Consulte as permissões, condições de redistribuição e limites de garantia e responsabilidade em [LICENSE](../../LICENSE).
