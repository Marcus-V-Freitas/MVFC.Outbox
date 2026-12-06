# MVFC.Outbox.MongoDB.EntityFrameworkCore

> 🇺🇸 [Read in English](README.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.MongoDB.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.MongoDB.EntityFrameworkCore)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.MongoDB.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.MongoDB.EntityFrameworkCore)

[Guia principal](../../README.pt-BR.md) · [Playground](../../playground/README.pt-BR.md)

Adiciona registros da Outbox ao EF Core na transação da aplicação. Usa o driver nativo do MongoDB nas operações do worker com o mapeamento BSON compartilhado e na inicialização da coleção e dos índices.

Suporta .NET 10 e .NET 11. Os dois targets usam EF Core 10 para manter a compatibilidade com o provedor MongoDB EF Core.

```sh
dotnet add package MVFC.Outbox.MongoDB.EntityFrameworkCore
```

`ProducerOnly` grava mensagens; `ConsumerProducer` também inicia o worker. O processamento manual usa o mesmo fluxo de confirmação (`IOutboxExecutionPersistence`). Para atualizar registros personalizados, veja a [migração para 4.0.0](../../README.pt-BR.md#atualização-para-400).

## Configuração e uso

Nos exemplos, estas variáveis pertencem à aplicação: `services`, `configuration`, `connection`, `ct`, `order` e `topicId`. Registre seu `DbContext` com `UseMongoDB` e mapeie `model.AddOutboxCollection()` em `OnModelCreating`.

Use a mesma conexão e o mesmo banco em `UseMongoDB` e `UseMongoDBEntityFramework`. Para uma coleção personalizada, combine `model.AddOutboxCollection("minha_outbox")` com `mongo.CollectionName = "minha_outbox"` nas opções do provider. Se inicializar os índices em uma etapa separada, use o mesmo `CollectionName` nela: o worker segue o modelo do EF, enquanto o inicializador usa a coleção configurada para criar os índices, incluindo o TTL.

```csharp
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.MongoDB.EntityFrameworkCore;
using MVFC.Outbox.MongoDB.EntityFrameworkCore.Extensions;
using MVFC.Outbox.MongoDB.Extensions;
using MVFC.Outbox.Publishing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using MongoDB.EntityFrameworkCore.Extensions;
using MongoDB.EntityFrameworkCore.Metadata;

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
        model.AddOutboxCollection();
    }
}

public sealed record Order(Guid Id, decimal Total);
```

* **Runtime e transações:** `EnqueueAsync` retorna `Staged`; chame `SaveChangesAsync` e confirme a transação para gravar as mensagens. Com o mapeamento BSON compartilhado, o worker usa gravações nativas condicionais. Mapeamentos personalizados mantêm leituras e gravações EF com controle de versão, conforme explicado abaixo.

  Transações no MongoDB exigem **replica set ou cluster sharded**.

* **Sem informar o tipo do contexto:** `UseMongoDBEntityFramework(mongo => ...)` usa um `DbContext` exclusivo da Outbox e não compartilha transações com outro contexto de negócio.

## Inicialização dedicada dos índices e coleções existentes

Quando `AddOutbox(...UseMongoDBEntityFramework...)` estiver configurado, resolva `IOutboxSchemaInitializer` diretamente. Para inicializar o schema em uma etapa separada, sem configurar tópicos nem iniciar o worker, use `AddMongoDBEntityFrameworkOutboxSchema`:

```csharp
using MVFC.Outbox.MongoDB.EntityFrameworkCore;
using MVFC.Outbox.MongoDB.EntityFrameworkCore.Extensions;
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

* `InitializeAsync` usa o driver nativo do MongoDB para criar a coleção da Outbox e os índices, incluindo o índice TTL em `ExpiresAtUtc` com `expireAfterSeconds: 0`. Gerencie as coleções de negócio separadamente.

* Documentos sem `ProjectId` ou `Attributes` continuam legíveis. Para documentos gravados antes de `DestinationKind` (`Transport = 0`, `Handler = 1`), atualize-os antes do deploy:

```javascript
db.outbox.updateMany(
  { DestinationKind: { $exists: false } },
  { $set: { DestinationKind: 0 } }
);
```

## Operações do worker e mapeamentos personalizados

| Etapa | Como funciona |
|---|---|
| Publicação | Prepara mensagens no contexto EF da aplicação. `SaveChangesAsync` e commit gravam os dados de negócio e a Outbox juntos. |
| Worker com mapeamento padrão | Usa o Driver nativo para reservar, renovar, concluir e registrar falhas de forma atômica, sem gravar entidades pendentes da aplicação. |
| Worker com mapeamento personalizado | Usa o adaptador EF ao detectar campos renomeados, conversores, representações BSON, propriedades shadow ou filtros globais. A seleção é automática; o fluxo de execução é o mesmo. |

O nome da coleção vem do modelo EF. Configure o mesmo banco e coleção no EF e na inicialização de schema. Ao personalizar o armazenamento, preserve os contratos numéricos de status e versão.

Execute a inicialização para adicionar `ix_outbox_ready` e `ix_outbox_retry`. Campos físicos personalizados exigem índices equivalentes gerenciados pela aplicação. Esses mapeamentos não usam a otimização nativa medida no benchmark.

## Atualização para 6.0.0

Pare produtores, workers e escritas administrativas; faça backup antes de migrar. O script abaixo parte do schema padrão 5.x. Use sua migration para tabelas, schemas ou campos físicos personalizados. Recompile os consumidores com `EventType`, `Attributes`, `RetryCount` e `Error`. Veja o [contrato e o rollback](../../README.pt-BR.md#atualização-para-600).

```javascript
const fields = [
  ["TopicId", "EventType"],
  ["AttributesJson", "Attributes"],
  ["Attempts", "RetryCount"],
  ["LastErrorCode", "Error"]
];

for (const [from, to] of fields) {
  if (db.outbox.findOne({ [from]: { $exists: true }, [to]: { $exists: true } }, { _id: 1 }) !== null) {
    throw new Error(`Conflicting fields: ${from} / ${to}`);
  }
}

for (const [from, to] of fields) {
  db.outbox.updateMany({ [from]: { $exists: true } }, { $rename: { [from]: to } });
}

db.outbox.updateMany(
  { ClaimedAtUtc: { $exists: false } },
  { $set: { ClaimedAtUtc: null } }
);
```

Selecione o banco correto no mongosh. O script rejeita documentos que contenham simultaneamente um nome antigo e seu substituto, para evitar sobrescrita. Campos ausentes são ignorados e execuções repetidas não sobrescrevem os novos campos. `ClaimedAtUtc` histórico permanece nulo; a próxima reserva registra o horário. Os índices existentes não precisam ser renomeados.

## Requisitos

- Aplicação destinada ao .NET 10 ou .NET 11.

- DbContext MongoDB EF Core com o mapeamento da Outbox. A publicação transacional exige MongoDB configurado como replica set ou cluster fragmentado.

- Para desenvolvimento, use o SDK .NET 11 de [global.json](../../global.json) e suporte ao target .NET 10. Playground e testes de integração também exigem Docker em execução. Veja o [guia do playground](../../playground/README.pt-BR.md).

## Contribuição

Veja o ambiente, build com Cake e padrões de testes e cobertura em [CONTRIBUTING.md](../../CONTRIBUTING.md). As dependências estão em [Directory.Packages.props](../../Directory.Packages.props).

## Licença

Distribuído sob a **Apache License 2.0**. Consulte as permissões, condições de redistribuição e limites de garantia e responsabilidade em [LICENSE](../../LICENSE).
