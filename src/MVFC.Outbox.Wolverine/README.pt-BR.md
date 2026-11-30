# MVFC.Outbox.Wolverine

[English](README.md) · [Guia principal](../../README.pt-BR.md) · [Playground](../../playground/README.pt-BR.md) · [Apache-2.0](../../LICENSE)

Publicação confirmada da Outbox pelos senders públicos de transporte inline do Wolverine (`IOutboxTransport`).

Suporta .NET 10 e .NET 11.

```sh
dotnet add package MVFC.Outbox.Wolverine
```

## Configuração e uso

Os trechos usam os serviços e variáveis da aplicação: `services`, `configuration`, `connection`, `ct`, `order` e `topicId`. Registre os serviços antes de construir o host e resolva publisher/database no mesmo escopo. Para GCP Pub/Sub, prefira [MVFC.Outbox.GcpPubSub](../MVFC.Outbox.GcpPubSub/README.pt-BR.md), que registra `WolverineOutboxTransport` e `GcpPubSubEndpointResolver` juntos.

```csharp
using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.DependencyInjection;
using MVFC.Outbox.GcpPubSub;
using MVFC.Outbox.PostgreSql;
using MVFC.Outbox.Transport;

// UseGcpPubSub registra WolverineOutboxTransport e GcpPubSubEndpointResolver.
services.AddOutbox(configuration, outbox => outbox.ConsumerProducer()
    .MapAggregate<Order, Guid>(order => order.Id, "order")
    .UsePostgreSql<ApplicationDbContext>(connection)
    .UseGcpPubSub(pubsub => pubsub.ProjectId = "my-project"));

// O dispatcher resolve este adaptador e o chama após reservar a mensagem.
var transport = scope.ServiceProvider.GetRequiredService<IOutboxTransport>();
await transport.PublishAsync(storedMessage, "orders-created", ct);
```

## Arquitetura e contrato do envelope

* **Por que senders inline em vez do durable store do Wolverine:** usar o durable store do Wolverine introduziria um segundo schema de persistência e separaria o ciclo de vida dos status numéricos, GUIDs de tópico e campos de retenção do `MVFC.Outbox`. Assim, o banco da Outbox permanece como fila durável única, e `WolverineOutboxTransport` aguarda diretamente o `ISender` inline público (ou `IWolverineOutboxSender` em overrides de projeto) para que rejeições do broker deixem o registro em `Error` para retry.
* **Requisitos de endpoint:** o runtime e o resolvedor devem concordar em endpoints `SendInline`. Endpoints duráveis sem envio inline são rejeitados.
* **Ponto sensível a versão:** no Wolverine 6.66, o agente interno de envio inline usa um bloco de retry que pode absorver falhas esgotadas; aguardar diretamente o sender público preserva a propagação de falhas para a Outbox. Revise [WolverineOutboxTransport](WolverineOutboxTransport.cs) e reexecute testes de falha de broker antes de atualizar o Wolverine.
* **Headers propagados e telemetria:** entradas customizadas de `AttributesJson` são copiadas para `envelope.Headers`, seguidas por `outbox-message-id`, `outbox-topic-id`, `aggregate-id`, `aggregate-type` e `schema-version`, com `CorrelationId = message.Id`. O Wolverine emite sua própria telemetria de transporte.
