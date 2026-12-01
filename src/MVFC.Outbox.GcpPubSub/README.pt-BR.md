# MVFC.Outbox.GcpPubSub

> 🇺🇸 [Read in English](README.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.GcpPubSub)](https://www.nuget.org/packages/MVFC.Outbox.GcpPubSub)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.GcpPubSub)](https://www.nuget.org/packages/MVFC.Outbox.GcpPubSub)

[Guia principal](../../README.pt-BR.md) · [Playground](../../playground/README.pt-BR.md)

Publica mensagens do `MVFC.Outbox` no GCP Pub/Sub por meio do Wolverine. Usa a detecção nativa de emulador do Google.

Suporta .NET 10 e .NET 11.

```sh
dotnet add package MVFC.Outbox.GcpPubSub
```

A configuração do transporte permanece igual em 4.0.0. A Outbox usa uma única pipeline para todos os provedores e repete a confirmação sem reenviar a mensagem na mesma aquisição. Um crash ainda pode causar reentrega: mantenha os efeitos no destino idempotentes. Veja o [guia de migração](../../README.pt-BR.md#atualização-para-400).

## Configuração e uso

Os exemplos usam os serviços e as variáveis da aplicação: `services`, `configuration`, `connection`, `ct`, `order` e `topicId`. Registre os serviços antes de construir o host. Resolva `IOutboxPublisher` e o `DbContext` no mesmo escopo de injeção de dependência (DI).

```csharp
using Google.Api.Gax;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.GcpPubSub;
using MVFC.Outbox.GcpPubSub.Extensions;
using MVFC.Outbox.PostgreSql;
using MVFC.Outbox.PostgreSql.Extensions;
using MVFC.Outbox.Publishing;
using Microsoft.Extensions.DependencyInjection;

services.AddOutbox(configuration, outbox => outbox.ConsumerProducer()
    .MapAggregate<Order, Guid>(order => order.Id, "order")
    .UsePostgreSql<ApplicationDbContext>(connection)
    .UseGcpPubSub(pubsub =>
    {
        pubsub.ProjectId = "my-project";
        pubsub.EmulatorDetection = EmulatorDetection.EmulatorOrProduction;
        pubsub.AutoProvision = false;
    }));

var created = Guid.Parse("78214bd7-451a-4896-88be-08d7fcfdc32a");
var audited = Guid.Parse("3b914e8e-e144-4f70-a520-e7d30dbe5bca");
await publisher.For(order).To(created, audited).EnqueueAsync(ct);
await database.SaveChangesAsync(ct);
```

### Tópicos e rotas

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

## Emulador, credenciais e override de projeto por publicação

* **Emulador vs produção:** para uso local, defina `PUBSUB_EMULATOR_HOST=localhost:8085`. Com `EmulatorDetection.EmulatorOrProduction`, essa variável seleciona o emulador. Sem ela, o cliente usa produção com Application Default Credentials (ADC).

  Quando `AutoProvision = false`, crie os tópicos antes de publicar.

* **Override de projeto por publicação:** use `.WithProjectId("billing-project")` para enviar essa publicação a `"billing-project"` por meio de `GcpPubSubOutboxSender`. O nome do tópico continua vindo de `Outbox:Topics[GUID]`, e as credenciais ou o emulador configurados continuam os mesmos.

  Crie o tópico e conceda permissão de publicação nesse projeto.

* **Atributos customizados e headers reservados:** toda mensagem publicada envia `outbox-message-id`, `outbox-topic-id`, `aggregate-id`, `aggregate-type` e `schema-version`, além dos itens de `.WithAttributes(...)` (que não podem sobrescrever essas chaves reservadas).

* **Semântica de entrega e limites:** `Processed` significa que o broker aceitou a mensagem; não significa que o consumidor a processou. A entrega é **pelo menos uma vez**. Consumidores devem usar `outbox-message-id` para evitar efeitos duplicados.

  Defina `MaximumPayloadBytes` (padrão `1.000.000` bytes UTF-8) deixando espaço para os atributos do Pub/Sub e mantenha `LeaseDuration` maior que `PublishTimeout`.

## Requisitos

- Aplicação destinada ao .NET 10 ou .NET 11.

- Project ID padrão do Google Cloud e mapeamentos de GUID para tópico. Em produção, configure Application Default Credentials com acesso para publicar nos tópicos de destino. Para o emulador, configure PUBSUB_EMULATOR_HOST e o modo nativo de detecção do emulador.

- Para desenvolver e executar o playground ou os testes de integração, use o SDK .NET 11 definido em [global.json](../../global.json).

  Para compilar os pacotes, também é necessário suporte ao target .NET 10. Mantenha o Docker em execução. Consulte o [guia do playground](../../playground/README.pt-BR.md).

## Contribuição

Consulte [CONTRIBUTING.md](../../CONTRIBUTING.md) para configurar o ambiente, executar o build com Cake e seguir os padrões de testes e cobertura. As versões das dependências ficam em [Directory.Packages.props](../../Directory.Packages.props).

## Licença

Distribuído sob a **Apache License 2.0**. Consulte as permissões, condições de redistribuição e limites de garantia e responsabilidade em [LICENSE](../../LICENSE).
