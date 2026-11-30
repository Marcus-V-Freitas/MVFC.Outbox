# MVFC.Outbox.GcpPubSub

[English](README.md) · [Guia principal](../../README.pt-BR.md) · [Playground](../../playground/README.pt-BR.md) · [Apache-2.0](../../LICENSE)

Transporte GCP Pub/Sub para `MVFC.Outbox` via Wolverine e detecção nativa de emulador Google.

Suporta .NET 10 e .NET 11.

```sh
dotnet add package MVFC.Outbox.GcpPubSub
```

## Configuração e uso

Os trechos usam os serviços e variáveis da aplicação: `services`, `configuration`, `connection`, `ct`, `order` e `topicId`. Registre os serviços antes de construir o host e resolva `IOutboxPublisher` e o `DbContext` no mesmo escopo DI.

```csharp
using Microsoft.Extensions.DependencyInjection;
using Google.Api.Gax;
using MVFC.Outbox.DependencyInjection;
using MVFC.Outbox.GcpPubSub;
using MVFC.Outbox.PostgreSql;
using MVFC.Outbox.Publishing;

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

* **Emulador vs produção:** localmente, defina `PUBSUB_EMULATOR_HOST=localhost:8085`. `EmulatorDetection.EmulatorOrProduction` aponta para o emulador quando essa variável existe e usa Application Default Credentials (ADC) em produção. `AutoProvision = false` exige que os tópicos já existam.
* **Override de projeto por publicação:** chamar `.WithProjectId("billing-project")` direciona essa publicação via `GcpPubSubOutboxSender` para `"billing-project"`, mantendo o nome físico do tópico resolvido de `Outbox:Topics[GUID]` e usando as mesmas credenciais/emulador configurados. Garanta que o tópico exista e tenha permissão naquele projeto.
* **Atributos customizados e headers reservados:** toda mensagem publicada envia `outbox-message-id`, `outbox-topic-id`, `aggregate-id`, `aggregate-type` e `schema-version`, além dos itens de `.WithAttributes(...)` (que não podem sobrescrever essas chaves reservadas).
* **Semântica de entrega e limites:** `Processed` significa aceite pelo broker, não execução pelo consumidor. A entrega é **pelo menos uma vez**; consumidores devem deduplicar por `outbox-message-id`. Mantenha `MaximumPayloadBytes` (padrão `1.000.000` bytes UTF-8) considerando o overhead de atributos do Pub/Sub e garanta que `LeaseDuration` supere `PublishTimeout`.
