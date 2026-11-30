# MVFC.Outbox.MongoDB

[English](README.md) · [Guia principal](../../README.pt-BR.md) · [Playground](../../playground/README.pt-BR.md) · [Apache-2.0](../../LICENSE)

Provedor MongoDB Driver da Outbox com lotes transacionais, reservas atômicas (`findOneAndUpdate`) e índices TTL.

Suporta .NET 10 e .NET 11.

```sh
dotnet add package MVFC.Outbox.MongoDB
```

## Configuração e uso

Os trechos usam os serviços e variáveis da aplicação: `services`, `configuration`, `connection`, `ct`, `order` e `topicId`. Registre os serviços antes de construir o host e resolva `IMongoClient`, `IOutboxPublisher` e `MongoOutboxSession` no **mesmo escopo DI**.

```csharp
using Microsoft.Extensions.DependencyInjection;
using MongoDB.Driver;
using MVFC.Outbox.DependencyInjection;
using MVFC.Outbox.MongoDB;
using MVFC.Outbox.Publishing;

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

* **Sessão externa (`MongoOutboxSession`):** obtenha a sessão a partir do **mesmo `IMongoClient`** usado pela Outbox e registre-a no mesmo escopo DI. `EnqueueAsync` retorna `Staged`, faz rollback se o chamador abortar e exige que a sessão permaneça ativa para chamadas seguintes nesse escopo.
* **Sem sessão externa:** `EnqueueAsync` insere todo o lote em sua própria transação MongoDB e retorna `Persisted` (sem atomicidade com gravações de negócio separadas).
* **Requisitos:** transações no MongoDB exigem **replica set ou cluster sharded**, e as coleções devem existir antes de iniciar a transação.
* **Leases:** reservas usam `findOneAndUpdate` atômico, impedindo que workers concorrentes reservem a mesma mensagem.

## Inicialização de índices, TTL e coleções existentes

Quando `AddOutbox(...UseMongoDB...)` estiver configurado, resolva `IOutboxSchemaInitializer` diretamente. Para uma etapa dedicada sem tópicos nem worker, use `AddMongoDBOutboxSchema`:

```csharp
using MVFC.Outbox.MongoDB;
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

* **Índices e TTL:** `InitializeAsync` cria a coleção e os índices de dispatch, busca por agregado, expiração de lease e um **índice TTL** em `ExpiresAtUtc` com `expireAfterSeconds: 0`. Apenas registros `Processed` recebem `ExpiresAtUtc`; a remoção pelo monitor TTL do MongoDB é assíncrona.
* **Coleções existentes:** documentos sem `ProjectId` ou `AttributesJson` continuam legíveis (roteamento padrão e sem atributos). Ao migrar documentos antigos que ainda não têm `DestinationKind` (`Transport = 0`, `Handler = 1`), atualize-os antes do deploy:

```javascript
db.outbox.updateMany(
  { DestinationKind: { $exists: false } },
  { $set: { DestinationKind: 0 } }
);
```
