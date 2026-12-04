# MVFC.Outbox.MongoDB

> 🇺🇸 [Read in English](README.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.MongoDB)](https://www.nuget.org/packages/MVFC.Outbox.MongoDB)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.MongoDB)](https://www.nuget.org/packages/MVFC.Outbox.MongoDB)

[Guia principal](../../README.pt-BR.md) · [Playground](../../playground/README.pt-BR.md)

Grava mensagens da Outbox com o MongoDB Driver nativo. Suporta lotes transacionais, reservas atômicas de mensagens (`findOneAndUpdate`) e índices TTL.

Suporta .NET 10 e .NET 11.

```sh
dotnet add package MVFC.Outbox.MongoDB
```

`ProducerOnly` grava mensagens; `ConsumerProducer` também inicia o worker. O processamento manual usa o mesmo fluxo de confirmação (`IOutboxExecutionPersistence`). Para atualizar registros personalizados, veja a [migração para 4.0.0](../../README.pt-BR.md#atualização-para-400).

## Configuração e uso

Nos exemplos, estas variáveis pertencem à aplicação: `services`, `configuration`, `connection`, `ct`, `order` e `topicId`. Registre os serviços antes de construir o host.

Resolva `IMongoClient`, `IOutboxPublisher` e `MongoOutboxSession` no **mesmo escopo de injeção de dependência (DI)**.

```csharp
using MVFC.Outbox.Extensions;
using MVFC.Outbox.MongoDB;
using MVFC.Outbox.MongoDB.Extensions;
using MVFC.Outbox.Publishing;
using Microsoft.Extensions.DependencyInjection;
using MongoDB.Driver;

services.AddOutbox(configuration, outbox => outbox.ProducerOnly()
    .MapAggregate<Order, Guid>(order => order.Id, "order")
    .UseMongoDB(mongo =>
    {
        mongo.ConnectionString = connection;
        mongo.DatabaseName = "orders";
        mongo.CollectionName = "outbox";
    }));

// Resolva estes serviços a partir do MESMO escopo DI.
var client = scope.ServiceProvider.GetRequiredService<IMongoClient>();
var publisher = scope.ServiceProvider.GetRequiredService<IOutboxPublisher>();
var outboxSession = scope.ServiceProvider.GetRequiredService<MongoOutboxSession>();
using var transaction = await client.StartSessionAsync(cancellationToken: ct);
transaction.StartTransaction();
outboxSession.Enlist(transaction);

await client.GetDatabase("orders").GetCollection<Order>("orders")
    .InsertOneAsync(transaction, order, cancellationToken: ct);
var receipt = await publisher.For(order).To(topicId).EnqueueAsync(ct); // WriteState = Staged
await transaction.CommitTransactionAsync(ct);
```

```csharp
using MongoDB.Bson;
using MongoDB.Bson.Serialization.Attributes;

public sealed class Order
{
    [BsonGuidRepresentation(GuidRepresentation.Standard)]
    public Guid Id { get; set; }

    public decimal Total { get; set; }
}
```

## Transações e concorrência

* **Sessão externa (`MongoOutboxSession`):** crie a sessão com o **mesmo `IMongoClient`** usado pela Outbox e associe-a ao mesmo escopo de injeção de dependência (DI). `EnqueueAsync` retorna `Staged`. Abortar a transação desfaz a gravação das mensagens.

  Mantenha a sessão associada ativa para as próximas chamadas de enfileiramento nesse escopo.

* **Sem sessão externa:** `EnqueueAsync` grava todo o lote em sua própria transação MongoDB e retorna `Persisted`. Essa transação não inclui gravações de negócio feitas separadamente.

* **Requisitos:** transações no MongoDB exigem **replica set ou cluster sharded**, e as coleções devem existir antes de iniciar a transação.

* **Leases:** reservas usam `findOneAndUpdate` atômico, impedindo que workers concorrentes reservem a mesma mensagem.

## Inicialização de índices, TTL e coleções existentes

Quando `AddOutbox(...UseMongoDB...)` estiver configurado, resolva `IOutboxSchemaInitializer` diretamente. Para inicializar o schema em uma etapa separada, sem configurar tópicos nem iniciar o worker, use `AddMongoDBOutboxSchema`:

```csharp
using MVFC.Outbox.MongoDB;
using MVFC.Outbox.MongoDB.Extensions;
using MVFC.Outbox.Persistence;

services.AddMongoDBOutboxSchema(mongo =>
{
    mongo.ConnectionString = connection;
    mongo.DatabaseName = "orders";
    mongo.CollectionName = "outbox";
});
await using var scope = provider.CreateAsyncScope();
await scope.ServiceProvider.GetRequiredService<IOutboxSchemaInitializer>().InitializeAsync(ct);
```

* **Índices e TTL:** `InitializeAsync` cria a coleção e os índices para processamento, busca por agregado e expiração de lease. Também cria um **índice TTL** em `ExpiresAtUtc` com `expireAfterSeconds: 0`. Apenas registros `Processed` recebem `ExpiresAtUtc`.

  O monitor TTL do MongoDB remove os registros expirados de forma assíncrona.

* **Coleções existentes:** documentos sem `ProjectId` ou `Attributes` continuam legíveis (roteamento padrão e sem atributos). Ao migrar documentos antigos que ainda não têm `DestinationKind` (`Transport = 0`, `Handler = 1`), atualize-os antes do deploy:

```javascript
db.outbox.updateMany(
  { DestinationKind: { $exists: false } },
  { $set: { DestinationKind: 0 } }
);
```

## Índices da aquisição ordenada

`FindOneAndUpdate` reserva cada mensagem de forma atômica, gera um token e incrementa `Version`. Renovação, conclusão e falha exigem o token atual e lease válido. Os filtros de data e lease permanecem iguais.

Antes de iniciar os workers, execute `IOutboxSchemaInitializer.InitializeAsync`. Ele mantém os índices anteriores, inclusive TTL, e adiciona:

| Índice | Ordenação |
|---|---|
| `ix_outbox_ready` | Status, prioridade, antiguidade na fila e ID para mensagens novas. |
| `ix_outbox_retry` | As mesmas chaves, com a direção de status usada nos retries. |

`IsTerminal` fica depois das chaves de ordenação. O filtro aceita valores diferentes de `true`, incluindo campo ausente; colocá-lo no início impediria aproveitar a ordenação do índice.

Valide os planos com volumes reais de mensagens adiadas e leases ativos: os índices não garantem escalabilidade linear. Não há novo requisito de MongoDB 8 nem lock na aplicação.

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

- Acesso ao MongoDB via MongoDB.Driver. A publicação transacional exige replica set ou cluster fragmentado; um servidor standalone não suporta essas transações.

- Para desenvolvimento, use o SDK .NET 11 de [global.json](../../global.json) e suporte ao target .NET 10. Playground e testes de integração também exigem Docker em execução. Veja o [guia do playground](../../playground/README.pt-BR.md).

## Contribuição

Veja o ambiente, build com Cake e padrões de testes e cobertura em [CONTRIBUTING.md](../../CONTRIBUTING.md). As dependências estão em [Directory.Packages.props](../../Directory.Packages.props).

## Licença

Distribuído sob a **Apache License 2.0**. Consulte as permissões, condições de redistribuição e limites de garantia e responsabilidade em [LICENSE](../../LICENSE).
