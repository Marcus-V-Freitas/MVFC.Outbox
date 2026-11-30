# MVFC.Outbox

> 🇺🇸 [Read in English](README.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox)](https://www.nuget.org/packages/MVFC.Outbox)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox)](https://www.nuget.org/packages/MVFC.Outbox)

[Guia principal](../../README.pt-BR.md) · [Playground](../../playground/README.pt-BR.md)

Contratos, builders de DI, publicação de fotografias de entidades, backoff, backoffice e worker da Outbox.

Suporta .NET 10 e .NET 11.

```sh
dotnet add package MVFC.Outbox
```

## Namespaces

| Namespace | Principais tipos |
|---|---|
| `MVFC.Outbox.Aggregates` | `AggregateMapping`, `AggregateRegistry` |
| `MVFC.Outbox.Configuration` | `OutboxBuilder`, `OutboxOptions`, `OutboxMode` |
| `MVFC.Outbox.DependencyInjection` | Extensão `AddOutbox` |
| `MVFC.Outbox.Publishing` | `IOutboxPublisher`, `For`/`ForEach`, `OutboxMessageBuilder`, `OutboxReceipt`, `OutboxWriteState` |
| `MVFC.Outbox.Messages` | `OutboxMessage`, `OutboxStatus`, `OutboxDestinationKind` |
| `MVFC.Outbox.Handlers` | `IOutboxHandler<T>`, `OutboxHandlerContext<T>` |
| `MVFC.Outbox.Persistence` | `IOutboxStore`, `IOutboxSchemaInitializer` |
| `MVFC.Outbox.Processing` | `OutboxDispatcher`, `OutboxWorker`, `OutboxAdministration`, `RetryDelay` |
| `MVFC.Outbox.Transport` | `IOutboxTransport` |
| `MVFC.Outbox.Diagnostics` | Declarações internas de logging gerado |

## Configuração e uso

Os trechos usam os serviços e variáveis da aplicação: `services`, `configuration`, `connection`, `ct`, `order` e `topicId`. Registre os serviços antes de construir o host e resolva `IOutboxPublisher` e o contexto/sessão de banco no mesmo escopo DI.

```csharp
using MVFC.Outbox.DependencyInjection;
using MVFC.Outbox.Publishing;
using MVFC.Outbox.Handlers;
using MVFC.Outbox.MongoDB;

services.AddOutbox(configuration, outbox => outbox
    .ProducerOnly()
    .MapAggregate<Order, Guid>(order => order.Id, "order")
    .UseMongoDB(mongo =>
    {
        mongo.ConnectionString = connection;
        mongo.DatabaseName = "orders";
    }));

var topicId = Guid.Parse("78214bd7-451a-4896-88be-08d7fcfdc32a");
await publisher.For(order).To(topicId).EnqueueAsync(ct);
await publisher.ForEach(orders).To(topicId).EnqueueAsync(ct);
```

Combine `MVFC.Outbox` com um provedor de persistência (o exemplo usa `MVFC.Outbox.MongoDB`). Configure `Topics` antes de chamar `.To(...)` e `HandlerRoutes` antes de chamar `.ToHandler(...)`.

### Múltiplos destinos, override de projeto e atributos customizados

`OutboxMessageBuilder` é imutável. `.To(...)` e `.ToHandler(...)` aceitam `params IEnumerable<Guid>`:

```csharp
var createdTopic = Guid.Parse("78214bd7-451a-4896-88be-08d7fcfdc32a");
var auditedTopic = Guid.Parse("3b914e8e-e144-4f70-a520-e7d30dbe5bca");

await publisher.For(order)
    .To(createdTopic, auditedTopic)
    .WithProjectId("billing-project")
    .WithAttributes(new Dictionary<string, string>
    {
        ["source"] = "checkout",
        ["trace-id"] = "trace-123"
    })
    .WithPriority(1)
    .EnqueueAsync(ct);
```

* `WithProjectId(string?)` sobrescreve o projeto padrão do transporte apenas para esta operação (`null` restaura o padrão).
* `WithAttributes(...)` copia o dicionário informado (`null` limpa atributos customizados). Chaves não podem ser vazias, valores não podem ser `null` e chaves reservadas da biblioteca não podem ser substituídas: `outbox-message-id`, `outbox-topic-id`, `aggregate-id`, `aggregate-type`, `schema-version`.
* `WithMessageIds(params Guid[])` informa IDs explícitos (1 por mensagem gerada: `entidades × destinos`), não vazios e distintos. Quando omitido, gera `Guid.NewGuid()` por mensagem.
* `WithPriority(int)` define a prioridade da mensagem (padrão `0`).

### Tópicos, rotas e handlers transacionais

```json
{
  "Outbox": {
    "Topics": {
      "78214bd7-451a-4896-88be-08d7fcfdc32a": "orders-created",
      "3b914e8e-e144-4f70-a520-e7d30dbe5bca": "orders-audited"
    },
    "HandlerRoutes": {
      "a6d21ecc-9cd9-4486-8174-e7f3cae7acb8": "order"
    }
  }
}
```

```csharp
var routeId = Guid.Parse("a6d21ecc-9cd9-4486-8174-e7f3cae7acb8");
await publisher.For(order).ToHandler(routeId).EnqueueAsync(ct);
```

Registre `Handle<TMessage, THandler>()` após `MapAggregate` no processo consumidor/worker:

```csharp
using MVFC.Outbox.DependencyInjection;
using MVFC.Outbox.Handlers;
using MVFC.Outbox.MongoDB;

services.AddOutbox(configuration, outbox => outbox.ConsumerProducer()
    .MapAggregate<Order, Guid>(order => order.Id, "order")
    .UseMongoDB(mongo =>
    {
        mongo.ConnectionString = connection;
        mongo.DatabaseName = "orders";
    })
    .Handle<Order, ProcessOrderHandler>());

public sealed class ProcessOrderHandler : IOutboxHandler<Order>
{
    public ValueTask HandleAsync(OutboxHandlerContext<Order> context, CancellationToken ct)
    {
        Console.WriteLine($"Handling {context.Message.Id}, message {context.MessageId}, attempt {context.Attempt}");
        return ValueTask.CompletedTask;
    }
}

public sealed record Order(Guid Id, decimal Total);
```

* Cada execução de handler roda em um escopo DI exclusivo e recebe `Message`, `MessageId`, `RouteId`, `AggregateId`, `AggregateType`, `Attempt`, `ProjectId` e `Attributes`.
* Handlers devem confirmar seus efeitos antes de retornar e respeitar `CancellationToken` (`HandlerTimeout` tem padrão de `30s` e deve ser menor que `LeaseDuration`).
* A entrega é **pelo menos uma vez**; efeitos persistentes exigem idempotência por `context.MessageId`. Veja o [exemplo completo com recibo transacional](../../playground/MVFC.Outbox.Playground.MongoDB/ProcessOrderHandler.cs).
* Rotas ou handlers ausentes geram erros terminais (`IsTerminal = true`), sem fallback para Pub/Sub.

## Administração (Backoffice)

Resolva `OutboxAdministration` para consultar falhas e reenfileirar mensagens após corrigir o problema raiz:

```csharp
var errors = await administration.GetErrorsAsync(100, ct);
var requeued = await administration.RequeueAsync(messageId, ct);
```

`RequeueAsync` aceita registros `Error` sem lease ativo e reinicia `Attempts`, `IsTerminal`, agendamento, tempo de fila e `LastErrorCode`, preservando identidade, payload, destino e prioridade.

## Campos do registro da Outbox

| Grupo de campos | Finalidade |
|---|---|
| `Id`, `TopicId` | ID estável da mensagem e GUID lógico do destino |
| `AggregateId`, `AggregateType`, `MessageType` | Identidade da entidade e alias estável, independente de nomes de assembly CLR |
| `DestinationKind` | `Transport = 0` ou `Handler = 1`; persiste a escolha sem fallback |
| `ProjectId`, `AttributesJson` | Override opcional de projeto e snapshot JSON dos atributos customizados |
| `Payload`, `SchemaVersion` | Snapshot JSON da entidade e versão do schema do envelope (atualmente `1`) |
| `Status`, `Attempts`, `IsTerminal`, `LastErrorCode` | Ciclo de vida numérico (`Pending = 0`, `Error = 1`, `Processed = 2`), contagem e classificação sanitizada do erro |
| `Priority`, `CreatedAtUtc`, `QueuedAtUtc`, `NextAttemptAtUtc` | Ordenação de seleção e agendamento exponencial com jitter |
| `LeaseToken`, `LeaseUntilUtc`, `Version` | Reserva exclusiva e concorrência otimista |
| `ProcessedAtUtc`, `ExpiresAtUtc` | Conclusão no destino e retenção do registro processado |

## Timeouts e encerramento

`PublishTimeout` e `HandlerTimeout` cancelam o token da mensagem, independentemente do token de encerramento do worker. Um timeout individual não encerra o worker. Uma operação cancelada pode ser reagendada após a gravação do resultado com lease válido; o shutdown deixa o trabalho não confirmado recuperável após a expiração do lease.

O dispatcher aguarda todas as operações já iniciadas antes de sair da janela de processamento, inclusive quando o shutdown interrompe a confirmação de resultados. Novas reservas param quando o token do host é cancelado. O prazo de encerramento do host e o término forçado do processo continuam sendo limites externos para a conclusão graciosa.

O cancelamento é cooperativo: handlers precisam propagar o token recebido às operações de I/O. A API de envio inline do Wolverine não expõe cancelamento para um envio já iniciado; por isso, a biblioteca aguarda seu término real. Configure timeouts adequados no cliente subjacente. Um timeout não comprova falha ou rollback de um efeito externo. Mantenha os efeitos idempotentes pelo ID estável da mensagem, especialmente quando a execução puder ultrapassar o lease.

## Requisitos

- Aplicação consumidora direcionada a .NET 10 ou .NET 11.
- Host .NET com injeção de dependência e um provedor de persistência. Configure um transporte para publicar em tópicos ou registre handlers tipados para processamento local.
- Para desenvolver, executar o playground ou os testes de integração: SDK .NET 11 conforme [global.json](../../global.json), suporte ao target .NET 10 para compilar os pacotes e Docker em execução. Consulte o [guia do playground](../../playground/README.pt-BR.md).

## Contribuição

Consulte [CONTRIBUTING.md](../../CONTRIBUTING.md) para preparar o ambiente, executar o build com Cake e seguir os padrões de testes e cobertura. As versões das dependências são centralizadas em [Directory.Packages.props](../../Directory.Packages.props).

## Licença

Distribuído sob a **Apache License 2.0**. O texto completo, incluindo permissões, condições de redistribuição e limitações de garantia e responsabilidade, está em [LICENSE](../../LICENSE).
