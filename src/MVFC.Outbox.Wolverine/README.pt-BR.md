# MVFC.Outbox.Wolverine

> 🇺🇸 [Read in English](README.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.Wolverine)](https://www.nuget.org/packages/MVFC.Outbox.Wolverine)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.Wolverine)](https://www.nuget.org/packages/MVFC.Outbox.Wolverine)

[Guia principal](../../README.pt-BR.md) · [Playground](../../playground/README.pt-BR.md)

Publica mensagens da Outbox pelos senders públicos inline do Wolverine e aguarda a confirmação (`IOutboxTransport`).

Suporta .NET 10 e .NET 11.

```sh
dotnet add package MVFC.Outbox.Wolverine
```

A configuração do transporte permanece igual em 4.0.0. A Outbox usa uma única pipeline para todos os provedores e repete a confirmação sem reenviar a mensagem na mesma aquisição. Um crash ainda pode causar reentrega: mantenha os efeitos no destino idempotentes. Veja o [guia de migração](../../README.pt-BR.md#atualização-para-400).

## Configuração e uso

Os exemplos usam os serviços e as variáveis da aplicação: `services`, `configuration`, `connection`, `ct`, `order` e `topicId`. Registre os serviços antes de construir o host. Resolva os serviços de publicação e banco no mesmo escopo DI.

Para GCP Pub/Sub, prefira [MVFC.Outbox.GcpPubSub](../MVFC.Outbox.GcpPubSub/README.pt-BR.md), que registra `WolverineOutboxTransport` e `GcpPubSubEndpointResolver` juntos.

```csharp
using MVFC.Outbox.Extensions;
using MVFC.Outbox.GcpPubSub;
using MVFC.Outbox.GcpPubSub.Extensions;
using MVFC.Outbox.PostgreSql;
using MVFC.Outbox.PostgreSql.Extensions;
using MVFC.Outbox.Transport;
using Microsoft.Extensions.DependencyInjection;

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

* **Por que senders inline em vez do durable store do Wolverine:** o durable store do Wolverine adicionaria um segundo schema de persistência. O acompanhamento da entrega ficaria separado dos status numéricos, GUIDs de tópico e campos de retenção do `MVFC.Outbox`.

  Por isso, o banco da Outbox permanece como a única fila persistente. `WolverineOutboxTransport` aguarda o `ISender` inline público (ou `IWolverineOutboxSender` quando há override de projeto). Se o broker rejeitar a mensagem, o registro fica em `Error` para uma nova tentativa pela Outbox.

* **Requisitos de endpoint:** configure o runtime e o resolvedor para usar endpoints `SendInline`. Endpoints duráveis que não usam envio inline são rejeitados.

* **Comportamento dependente da versão:** no Wolverine 6.66, o agente interno de envio inline pode deixar de propagar falhas após esgotar seus retries. Aguardar diretamente o sender público permite que essas falhas cheguem à Outbox.

  Revise [WolverineOutboxTransport](WolverineOutboxTransport.cs) e reexecute testes de falha de broker antes de atualizar o Wolverine.

* **Headers propagados e telemetria:** entradas customizadas de `AttributesJson` são copiadas para `envelope.Headers`, seguidas por `outbox-message-id`, `outbox-topic-id`, `aggregate-id`, `aggregate-type` e `schema-version`, com `CorrelationId = message.Id`.

  O Wolverine emite sua própria telemetria de transporte.

## Requisitos

- Aplicação destinada ao .NET 10 ou .NET 11.

- Host Wolverine configurado, IOutboxEndpointResolver e senders inline com confirmação para os destinos. Use o pacote GCP Pub/Sub para a integração pronta com Pub/Sub.

- Para desenvolver e executar o playground ou os testes de integração, use o SDK .NET 11 definido em [global.json](../../global.json).

  Para compilar os pacotes, também é necessário suporte ao target .NET 10. Mantenha o Docker em execução. Consulte o [guia do playground](../../playground/README.pt-BR.md).

## Contribuição

Consulte [CONTRIBUTING.md](../../CONTRIBUTING.md) para configurar o ambiente, executar o build com Cake e seguir os padrões de testes e cobertura. As versões das dependências ficam em [Directory.Packages.props](../../Directory.Packages.props).

## Licença

Distribuído sob a **Apache License 2.0**. Consulte as permissões, condições de redistribuição e limites de garantia e responsabilidade em [LICENSE](../../LICENSE).
