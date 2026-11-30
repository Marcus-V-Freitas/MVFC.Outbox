# MVFC.Outbox.GcpPubSub

> 🇧🇷 [Leia em Português](README.pt-BR.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.GcpPubSub)](https://www.nuget.org/packages/MVFC.Outbox.GcpPubSub)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.GcpPubSub)](https://www.nuget.org/packages/MVFC.Outbox.GcpPubSub)

[Main guide](../../README.md) · [Playground](../../playground/README.md)

GCP Pub/Sub transport for `MVFC.Outbox` through Wolverine and Google's native emulator detection.

Supports .NET 10 and .NET 11.

```sh
dotnet add package MVFC.Outbox.GcpPubSub
```

## Configuration and usage

Snippets use application services and variables: `services`, `configuration`, `connection`, `ct`, `order` and `topicId`. Register services before building the host and resolve `IOutboxPublisher` and your `DbContext` in the same DI scope.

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

### Topics and routes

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

## Emulator, credentials, and per-publication project overrides

* **Emulator vs production:** locally, set `PUBSUB_EMULATOR_HOST=localhost:8085`. `EmulatorDetection.EmulatorOrProduction` targets the emulator when that variable is present and uses Application Default Credentials (ADC) in production. `AutoProvision = false` requires topics to exist beforehand.
* **Per-publication project override:** calling `.WithProjectId("billing-project")` routes that publication through `GcpPubSubOutboxSender` to `"billing-project"` while keeping the physical topic name resolved from `Outbox:Topics[GUID]`, using the same configured credentials/emulator. Ensure the topic exists and permissions are granted in that project.
* **Custom attributes & reserved headers:** every published message includes `outbox-message-id`, `outbox-topic-id`, `aggregate-id`, `aggregate-type` and `schema-version`, plus any `.WithAttributes(...)` entries (which cannot overwrite those reserved keys).
* **Delivery semantics & quotas:** `Processed` means broker acceptance, not consumer execution. Delivery is **at least once**; consumers must deduplicate using `outbox-message-id`. Keep `MaximumPayloadBytes` (default `1,000,000` UTF-8 bytes) small enough to accommodate Pub/Sub attribute overhead, and ensure `LeaseDuration` exceeds `PublishTimeout`.

## Requirements

- A consumer application targeting .NET 10 or .NET 11.
- A default Google Cloud project ID and GUID-to-topic mappings. In production, configure Application Default Credentials with access to publish to the destination topics. For the emulator, configure PUBSUB_EMULATOR_HOST and the native emulator detection mode.
- For development, the playground or integration tests: the .NET 11 SDK selected by [global.json](../../global.json), .NET 10 targeting support to build the packages, and Docker running. See the [playground guide](../../playground/README.md).

## Contributing

See [CONTRIBUTING.md](../../CONTRIBUTING.md) to prepare the environment, run the Cake build and follow the testing and coverage conventions. Dependency versions are centralized in [Directory.Packages.props](../../Directory.Packages.props).

## License

Distributed under the **Apache License 2.0**. See [LICENSE](../../LICENSE) for the complete terms, including permissions, redistribution conditions, and warranty and liability limitations.
