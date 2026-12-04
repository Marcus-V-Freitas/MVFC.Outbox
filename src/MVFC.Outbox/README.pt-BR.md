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

Os providers integrados implementam `IOutboxExecutionPersistence`. O worker usa slots independentes, manutenção separada e o mesmo fluxo de execução em todos os dispatchers, inclusive quando construídos diretamente.

- **Confirmação:** tenta gravar o resultado sem repetir a entrega na mesma reserva. `ConfirmationRetryAttempts` inclui a primeira tentativa e também limita a recuperação de falhas transitórias de renovação. Não há espera após a última falha.
- **Encerramento:** pode confirmar trabalhos já concluídos dentro do prazo de drenagem.
- **Falhas do classificador:** se `FailureClassifier` lançar exceção, registra o erro e trata a falha original como transitória. Lease, limite de tentativas e cancelamento continuam valendo.
- **Lease fixo:** desabilitar renovação faz ignorar `LeaseRenewalInterval`; as validações de timeout e margem de relógio permanecem.
- **Providers personalizados:** implemente `IOutboxExecutionPersistence` para processar. Em `ProducerOnly`, basta `IOutboxPersistence`.

Veja a [referência de opções](../../README.pt-BR.md#operação-padrões-e-backoffice) e o [guia de execução](../../EXECUTION.pt-BR.md) para cancelamento e migração. Retenção e TTL nativo do MongoDB mantêm as mesmas regras.
```sh
dotnet add package MVFC.Outbox
```

## Configuração básica e avançada

Na seção `Outbox`, configure modo, destinos, paralelismo, timeouts de publicação/handler, retry das mensagens e retenção. Veja o [appsettings básico e a referência avançada](../../README.pt-BR.md#operação-padrões-e-backoffice).

A biblioteca calcula o lease quando não há override e usa cinco slots quando o paralelismo é `null`. O lote limita apenas admissões por dispatch manual. Recuperação de confirmação/renovação usa backoff próprio, sem depender do retry das mensagens.

Ajustes técnicos ficam em `Outbox:Advanced` ou em `outbox.Options.Advanced` dentro do callback de `AddOutbox`:

```csharp
outbox.Options.Advanced.ConfirmationTimeout = TimeSpan.FromSeconds(15);
outbox.Options.Advanced.LeaseDuration = null; // Usa o cálculo automático.
```

As propriedades antigas continuam encaminhando para o mesmo objeto avançado. Valores conflitantes entre os dois caminhos JSON são rejeitados; o builder é aplicado depois da configuração. Veja as [mudanças de comportamento em 5.0.0](../../README.pt-BR.md#atualização-para-500).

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

Nos exemplos, estas variáveis pertencem à aplicação: `services`, `configuration`, `connection`, `ct`, `order` e `topicId`. Registre os serviços antes de construir o host. Resolva `IOutboxPublisher` e o contexto/sessão de banco no mesmo escopo de injeção de dependência (DI).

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

`RequeueAsync` aceita registros `Error` sem lease ativo. Ele reinicia `RetryCount`, `IsTerminal`, agendamento, tempo de fila e `Error`. A identidade, o payload, o destino e a prioridade são preservados.

## Campos do registro da Outbox

`EventType` é o GUID do destino; `Attributes` mantém os atributos como texto JSON; `RetryCount` conta falhas de processamento persistidas, incluindo a primeira. `Error` guarda o código sanitizado. O ID do agregado continua sendo texto para suportar diferentes tipos de chave. Veja a [migração de campos para 6.0.0](../../README.pt-BR.md#atualização-para-600).

| Grupo de campos | Finalidade |
|---|---|
| `Id`, `EventType` | ID estável da mensagem e GUID lógico do destino |
| `AggregateId`, `AggregateType`, `MessageType` | Identidade da entidade e alias estável, independente de nomes de assembly CLR |
| `DestinationKind` | `Transport = 0` ou `Handler = 1`; persiste a escolha sem fallback |
| `ProjectId`, `Attributes` | Projeto opcional para esta publicação e cópia JSON dos atributos customizados |
| `Payload`, `SchemaVersion` | Cópia JSON da entidade e versão do schema do envelope (atualmente `1`) |
| `Status`, `RetryCount`, `IsTerminal`, `Error` | Ciclo de vida numérico (`Pending = 0`, `Error = 1`, `Processed = 2`), contagem e classificação sanitizada do erro |
| `Priority`, `CreatedAtUtc`, `QueuedAtUtc`, `NextAttemptAtUtc` | Ordem de seleção e agendamento de retries com atraso exponencial e variação aleatória (jitter) |
| `ClaimedAtUtc` | Horário UTC da última aquisição; começa nulo, é preservado na renovação/conclusão e limpo no reenfileiramento administrativo |
| `LeaseToken`, `LeaseUntilUtc`, `Version` | Posse da reserva, validade do lease e versão do estado |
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

- Para desenvolvimento, use o SDK .NET 11 de [global.json](../../global.json) e suporte ao target .NET 10. Playground e testes de integração também exigem Docker em execução. Veja o [guia do playground](../../playground/README.pt-BR.md).

## Contribuição

Veja o ambiente, build com Cake e padrões de testes e cobertura em [CONTRIBUTING.md](../../CONTRIBUTING.md). As dependências estão em [Directory.Packages.props](../../Directory.Packages.props).

## Licença

Distribuído sob a **Apache License 2.0**. Consulte as permissões, condições de redistribuição e limites de garantia e responsabilidade em [LICENSE](../../LICENSE).
