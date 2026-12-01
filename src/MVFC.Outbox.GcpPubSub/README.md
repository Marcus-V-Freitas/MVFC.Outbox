# MVFC.Outbox.GcpPubSub

> 🇧🇷 [Leia em Português](README.pt-BR.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.GcpPubSub)](https://www.nuget.org/packages/MVFC.Outbox.GcpPubSub)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.GcpPubSub)](https://www.nuget.org/packages/MVFC.Outbox.GcpPubSub)

[Main guide](../../README.md) · [Playground](../../playground/README.md)

Publishes `MVFC.Outbox` messages to GCP Pub/Sub through Wolverine. Uses Google's native emulator detection.

Supports .NET 10 and .NET 11.

```sh
dotnet add package MVFC.Outbox.GcpPubSub
```

Transport configuration is unchanged in 4.0.0. The Outbox uses one execution pipeline for every persistence provider and retries confirmation without resending the message in the same acquisition. A process crash can still cause redelivery: keep destination effects idempotent. See the [migration guide](../../README.md#upgrading-to-400).

## Configuration and usage

The examples use the application's services and variables: `services`, `configuration`, `connection`, `ct`, `order` and `topicId`. Register services before building the host. Resolve `IOutboxPublisher` and your `DbContext` in the same dependency injection (DI) scope.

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

* **Emulator vs production:** for local use, set `PUBSUB_EMULATOR_HOST=localhost:8085`. With `EmulatorDetection.EmulatorOrProduction`, this variable selects the emulator. Without it, the client uses production with Application Default Credentials (ADC).

  When `AutoProvision = false`, create the topics beforehand.

* **Per-publication project override:** use `.WithProjectId("billing-project")` to send that publication to `"billing-project"` through `GcpPubSubOutboxSender`. The topic name still comes from `Outbox:Topics[GUID]`, and the configured credentials or emulator stay the same.

  Create the topic and grant publishing permissions in that project.

* **Custom attributes & reserved headers:** every published message includes `outbox-message-id`, `outbox-topic-id`, `aggregate-id`, `aggregate-type` and `schema-version`, plus any `.WithAttributes(...)` entries (which cannot overwrite those reserved keys).

* **Delivery semantics & quotas:** `Processed` means the broker accepted the message; it does not mean a consumer processed it. Delivery is **at least once**. Consumers must use `outbox-message-id` to prevent duplicate effects.

  Set `MaximumPayloadBytes` (default `1,000,000` UTF-8 bytes) to leave room for Pub/Sub attributes, and keep `LeaseDuration` greater than `PublishTimeout`.

## Requirements

- An application targeting .NET 10 or .NET 11.

- A default Google Cloud project ID and GUID-to-topic mappings. In production, configure Application Default Credentials with access to publish to the destination topics. For the emulator, configure PUBSUB_EMULATOR_HOST and the native emulator detection mode.

- For development, the playground and integration tests, use the .NET 11 SDK specified in [global.json](../../global.json).

  To build the packages, also install .NET 10 targeting support. Keep Docker running. See the [playground guide](../../playground/README.md).

## Contributing

See [CONTRIBUTING.md](../../CONTRIBUTING.md) to set up the environment, run the Cake build and follow the test and coverage conventions. Dependency versions are defined in [Directory.Packages.props](../../Directory.Packages.props).

## License

Distributed under the **Apache License 2.0**. See [LICENSE](../../LICENSE) for all terms: permissions, redistribution conditions, and limits on warranty and liability.
