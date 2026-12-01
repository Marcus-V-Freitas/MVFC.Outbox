# MVFC.Outbox

> 🇺🇸 [Read in English](README.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox)](https://www.nuget.org/packages/MVFC.Outbox)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox)](https://www.nuget.org/packages/MVFC.Outbox)

[Guia principal](../../README.pt-BR.md) · [Playground](../../playground/README.pt-BR.md)

Fornece contratos e builders de DI para publicar cópias das entidades (snapshots), agendar retries, administrar mensagens pelo backoffice e executar o worker da Outbox.

Suporta .NET 10 e .NET 11.

Os provedores integrados implementam o contrato `IOutboxExecutionPersistence` para renovar automaticamente as reservas de mensagens (leases) e tentar gravar cada resultado separadamente, dentro do limite de tentativas configurado.

O worker processa mensagens em posições de execução independentes (slots) e executa a manutenção separadamente. Ele pode confirmar trabalhos concluídos durante o encerramento. Todo dispatcher usa esse fluxo, inclusive quando construído diretamente. Provedores personalizados precisam de `IOutboxExecutionPersistence` para processar; em `ProducerOnly`, basta `IOutboxPersistence`.

Veja [configuração da execução, limites do cancelamento e migração de versão](../../EXECUTION.pt-BR.md). As regras de retenção e TTL nativo do MongoDB continuam as mesmas.

`ConfirmationRetryAttempts` inclui a primeira tentativa e limita tanto a confirmação do resultado quanto a recuperação de falhas transitórias de renovação. Não há espera de retry após a última tentativa malsucedida.

Se `FailureClassifier` lançar exceção, a biblioteca registra o erro do classificador e trata a falha original como transitória. As regras de propriedade do lease, limite de tentativas e cancelamento continuam valendo.

Com a renovação desabilitada, `LeaseRenewalInterval` é ignorado. As margens de timeout e relógio do lease fixo continuam sendo validadas. Consulte a [referência completa de opções](../../README.pt-BR.md#operação-padrões-e-backoffice).

```sh
dotnet add package MVFC.Outbox
```

## Namespaces

| Namespace | Principais tipos |
|---|---|
| `MVFC.Outbox.Aggregates` | `AggregateMapping`, `AggregateRegistry` |
| `MVFC.Outbox.Configuration` | `OutboxBuilder`, `OutboxOptions`, `OutboxMode` |
| `MVFC.Outbox.Extensions` | Extensões `AddOutbox`, `For`/`ForEach` |
| `MVFC.Outbox.Publishing` | `IOutboxPublisher`, `OutboxMessageBuilder`, `OutboxReceipt`, `OutboxWriteState` |
| `MVFC.Outbox.Messages` | `OutboxMessage`, `OutboxStatus`, `OutboxDestinationKind` |
| `MVFC.Outbox.Handlers` | `IOutboxHandler<T>`, `OutboxHandlerContext<T>` |
| `MVFC.Outbox.Persistence` | `IOutboxPersistence`, `IOutboxExecutionPersistence`, `IOutboxSchemaInitializer` |
| `MVFC.Outbox.Processing` | `OutboxDispatcher`, `OutboxWorker`, `OutboxAdministration`, `RetryDelay` |
| `MVFC.Outbox.Transport` | `IOutboxTransport` |
| `MVFC.Outbox.Diagnostics` | Declarações internas de logging gerado |

## Configuração e uso

Os exemplos usam os serviços e as variáveis da aplicação: `services`, `configuration`, `connection`, `ct`, `order` e `topicId`. Registre os serviços antes de construir o host. Resolva `IOutboxPublisher` e o contexto/sessão de banco no mesmo escopo de injeção de dependência (DI).

```csharp
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Handlers;
using MVFC.Outbox.MongoDB;
using MVFC.Outbox.MongoDB.Extensions;
using MVFC.Outbox.Publishing;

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

`OutboxMessageBuilder` é imutável: cada chamada de configuração retorna um novo builder. `.To(...)` e `.ToHandler(...)` aceitam `params IEnumerable<Guid>`:

```csharp
using MVFC.Outbox.Extensions;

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

* `WithAttributes(...)` copia o dicionário informado (`null` limpa atributos customizados).

  Chaves não podem ser vazias, valores não podem ser `null` e chaves reservadas da biblioteca não podem ser substituídas: `outbox-message-id`, `outbox-topic-id`, `aggregate-id`, `aggregate-type`, `schema-version`.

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
using MVFC.Outbox.Extensions;

var routeId = Guid.Parse("a6d21ecc-9cd9-4486-8174-e7f3cae7acb8");
await publisher.For(order).ToHandler(routeId).EnqueueAsync(ct);
```

Registre `Handle<TMessage, THandler>()` após `MapAggregate` no processo consumidor/worker:

```csharp
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Handlers;
using MVFC.Outbox.MongoDB;
using MVFC.Outbox.MongoDB.Extensions;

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

* Handlers devem confirmar seus efeitos antes de retornar e respeitar `CancellationToken`. `HandlerTimeout` tem padrão de `30s`; sem renovação, timeout e margem de confirmação precisam caber em `LeaseDuration`.

* A entrega é **pelo menos uma vez**; efeitos persistentes exigem idempotência por `context.MessageId`. Veja o [exemplo completo com recibo transacional](../../playground/MVFC.Outbox.Playground.MongoDB/ProcessOrderHandler.cs).

* Rotas ou handlers ausentes geram erros terminais (`IsTerminal = true`), sem fallback para Pub/Sub.

### Persistência personalizada e processamento manual

Persistência é o componente que grava e consulta as mensagens da Outbox no banco. Registre um provedor personalizado com `outbox.UsePersistence<MinhaPersistencia>()`. Registros integrados como `UseMongoDB` e `UsePostgreSql` já fazem isso.

- `IOutboxPersistence` define gravação, reserva, transições de estado, administração e limpeza. É suficiente para `ProducerOnly`, que não processa mensagens.
- `IOutboxExecutionPersistence` estende esse contrato com renovação atômica e leitura sem rastreamento. É obrigatório para processar, mesmo com `EnableLeaseRenewal = false`, pois a confirmação ainda consulta o estado persistido.
- `ConsumerProducer` valida esse suporte no registro. No processamento manual, a validação ocorre ao resolver o dispatcher.

Resolva o dispatcher em um escopo de DI. Execução, retries de confirmação e encerramento seguem as mesmas regras no processamento manual e automático:

```csharp
using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.Processing;

await using var scope = host.Services.CreateAsyncScope(); // host é o host construído da aplicação
var dispatcher = scope.ServiceProvider.GetRequiredService<OutboxDispatcher>();
var result = await dispatcher.DispatchAsync(cancellationToken: ct);
```

A versão 4.0.0 substitui os nomes anteriores com `Store` e remove o fluxo alternativo de execução. Recompile as aplicações e siga a [tabela de migração](../../README.pt-BR.md#atualização-para-400). Não é necessária migração do banco.

## Administração (Backoffice)

Obtenha `OutboxAdministration` por DI para consultar falhas e reenfileirar mensagens após corrigir sua causa:

```csharp
var errors = await administration.GetErrorsAsync(100, ct);
var requeued = await administration.RequeueAsync(messageId, ct);
```

`RequeueAsync` aceita registros `Error` sem lease ativo. Ele reinicia `Attempts`, `IsTerminal`, agendamento, tempo de fila e `LastErrorCode`. A identidade, o payload, o destino e a prioridade são preservados.

## Campos do registro da Outbox

| Grupo de campos | Finalidade |
|---|---|
| `Id`, `TopicId` | ID estável da mensagem e GUID lógico do destino |
| `AggregateId`, `AggregateType`, `MessageType` | Identidade da entidade e alias estável, independente de nomes de assembly CLR |
| `DestinationKind` | `Transport = 0` ou `Handler = 1`; persiste a escolha sem fallback |
| `ProjectId`, `AttributesJson` | Projeto opcional para esta publicação e cópia JSON dos atributos customizados |
| `Payload`, `SchemaVersion` | Cópia JSON da entidade e versão do schema do envelope (atualmente `1`) |
| `Status`, `Attempts`, `IsTerminal`, `LastErrorCode` | Ciclo de vida numérico (`Pending = 0`, `Error = 1`, `Processed = 2`), contagem e classificação sanitizada do erro |
| `Priority`, `CreatedAtUtc`, `QueuedAtUtc`, `NextAttemptAtUtc` | Ordem de seleção e agendamento de retries com atraso exponencial e variação aleatória (jitter) |
| `LeaseToken`, `LeaseUntilUtc`, `Version` | Reserva exclusiva e concorrência otimista |
| `ProcessedAtUtc`, `ExpiresAtUtc` | Conclusão no destino e retenção do registro processado |

## Timeouts e encerramento

`PublishTimeout` e `HandlerTimeout` cancelam apenas o token da mensagem, independentemente do token de encerramento do worker. O timeout de uma mensagem não encerra o worker. Antes de reagendar uma operação cancelada, seu resultado precisa ser gravado com um lease válido.

Durante o encerramento do host, o trabalho não confirmado continua recuperável após a expiração do lease.

O dispatcher aguarda as operações já iniciadas antes de sair da janela de processamento. Isso também vale quando o encerramento interrompe a confirmação dos resultados. Ele para de reservar novas mensagens quando o token do host é cancelado.

A conclusão ainda depende do prazo de encerramento do host e de o processo não ser terminado à força.

O cancelamento é cooperativo: handlers precisam passar o token recebido às operações de I/O. A API de envio inline do Wolverine não permite cancelar um envio já iniciado; por isso, a biblioteca aguarda sua conclusão. Configure timeouts adequados no cliente de transporte.

Um timeout não comprova que um efeito externo falhou ou foi desfeito. Use o ID estável da mensagem para manter os efeitos idempotentes: repetir a mensagem não deve repetir seu efeito. Isso é especialmente necessário quando a execução pode ultrapassar o lease.

## Requisitos

- Aplicação destinada ao .NET 10 ou .NET 11.

- Host .NET com injeção de dependência e um provedor de persistência. Configure um transporte para publicar em tópicos ou registre handlers tipados para processamento local.

- Para desenvolver e executar o playground ou os testes de integração, use o SDK .NET 11 definido em [global.json](../../global.json).

  Para compilar os pacotes, também é necessário suporte ao target .NET 10. Mantenha o Docker em execução. Consulte o [guia do playground](../../playground/README.pt-BR.md).

## Contribuição

Consulte [CONTRIBUTING.md](../../CONTRIBUTING.md) para configurar o ambiente, executar o build com Cake e seguir os padrões de testes e cobertura. As versões das dependências ficam em [Directory.Packages.props](../../Directory.Packages.props).

## Licença

Distribuído sob a **Apache License 2.0**. Consulte as permissões, condições de redistribuição e limites de garantia e responsabilidade em [LICENSE](../../LICENSE).
