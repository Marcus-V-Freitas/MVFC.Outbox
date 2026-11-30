# MVFC.Outbox.Wolverine

> 🇺🇸 [Read in English](README.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.Wolverine)](https://www.nuget.org/packages/MVFC.Outbox.Wolverine)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.Wolverine)](https://www.nuget.org/packages/MVFC.Outbox.Wolverine)

[Guia principal](../../README.pt-BR.md) · [Playground](../../playground/README.pt-BR.md)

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

## Requisitos

- Aplicação consumidora direcionada a .NET 10 ou .NET 11.
- Host Wolverine configurado, IOutboxEndpointResolver e senders inline com confirmação para os destinos. Use o pacote GCP Pub/Sub para a integração pronta com Pub/Sub.
- Para desenvolver, executar o playground ou os testes de integração: SDK .NET 11 conforme [global.json](../../global.json), suporte ao target .NET 10 para compilar os pacotes e Docker em execução. Consulte o [guia do playground](../../playground/README.pt-BR.md).

## Contribuição

Consulte [CONTRIBUTING.md](../../CONTRIBUTING.md) para preparar o ambiente, executar o build com Cake e seguir os padrões de testes e cobertura. As versões das dependências são centralizadas em [Directory.Packages.props](../../Directory.Packages.props).

## Licença

Distribuído sob a **Apache License 2.0**. O texto completo, incluindo permissões, condições de redistribuição e limitações de garantia e responsabilidade, está em [LICENSE](../../LICENSE).
