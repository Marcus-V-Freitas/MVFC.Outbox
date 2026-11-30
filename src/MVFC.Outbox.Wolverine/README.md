# MVFC.Outbox.Wolverine

> 🇧🇷 [Leia em Português](README.pt-BR.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.Wolverine)](https://www.nuget.org/packages/MVFC.Outbox.Wolverine)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.Wolverine)](https://www.nuget.org/packages/MVFC.Outbox.Wolverine)

[Main guide](../../README.md) · [Playground](../../playground/README.md)

Confirmed Outbox publication through Wolverine's public inline transport senders (`IOutboxTransport`).

Supports .NET 10 and .NET 11.

```sh
dotnet add package MVFC.Outbox.Wolverine
```

## Configuration and usage

Snippets use application services and variables: `services`, `configuration`, `connection`, `ct`, `order` and `topicId`. Register services before building the host and resolve publisher/database in one scope. For GCP Pub/Sub, prefer [MVFC.Outbox.GcpPubSub](../MVFC.Outbox.GcpPubSub/README.md), which registers `WolverineOutboxTransport` and `GcpPubSubEndpointResolver` together.

```csharp
using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.DependencyInjection;
using MVFC.Outbox.GcpPubSub;
using MVFC.Outbox.PostgreSql;
using MVFC.Outbox.Transport;

// UseGcpPubSub registers WolverineOutboxTransport and GcpPubSubEndpointResolver.
services.AddOutbox(configuration, outbox => outbox.ConsumerProducer()
    .MapAggregate<Order, Guid>(order => order.Id, "order")
    .UsePostgreSql<ApplicationDbContext>(connection)
    .UseGcpPubSub(pubsub => pubsub.ProjectId = "my-project"));

// The dispatcher resolves this adapter and calls it after claiming a message.
var transport = scope.ServiceProvider.GetRequiredService<IOutboxTransport>();
await transport.PublishAsync(storedMessage, "orders-created", ct);
```

## Architecture and envelope contract

* **Why inline senders instead of Wolverine's durable store:** using Wolverine's durable store would introduce a second persistence schema and split lifecycle tracking from `MVFC.Outbox` numeric statuses, topic GUIDs and retention fields. Instead, the configured Outbox database is the single durable queue, and `WolverineOutboxTransport` awaits the public inline `ISender` (or `IWolverineOutboxSender` when project overrides apply) so broker rejections transition the record to `Error` for Outbox retry.
* **Endpoint requirements:** the runtime and resolver must agree on `SendInline` endpoints. Durable endpoints without inline sending are rejected.
* **Version-sensitive seam:** in Wolverine 6.66, the internal inline sending agent uses a retry block that can absorb exhausted send failures; awaiting the public sender directly preserves failure propagation to Outbox. Review [WolverineOutboxTransport](WolverineOutboxTransport.cs) and rerun broker failure tests before upgrading Wolverine.
* **Propagated headers & telemetry:** custom `AttributesJson` entries are copied into `envelope.Headers`, followed by `outbox-message-id`, `outbox-topic-id`, `aggregate-id`, `aggregate-type` and `schema-version`, with `CorrelationId = message.Id`. Wolverine emits its own transport telemetry.

## Requirements

- A consumer application targeting .NET 10 or .NET 11.
- A configured Wolverine host, an IOutboxEndpointResolver and confirmed inline senders for the destinations. Use the GCP Pub/Sub package for the ready-made Pub/Sub integration.
- For development, the playground or integration tests: the .NET 11 SDK selected by [global.json](../../global.json), .NET 10 targeting support to build the packages, and Docker running. See the [playground guide](../../playground/README.md).

## Contributing

See [CONTRIBUTING.md](../../CONTRIBUTING.md) to prepare the environment, run the Cake build and follow the testing and coverage conventions. Dependency versions are centralized in [Directory.Packages.props](../../Directory.Packages.props).

## License

Distributed under the **Apache License 2.0**. See [LICENSE](../../LICENSE) for the complete terms, including permissions, redistribution conditions, and warranty and liability limitations.
