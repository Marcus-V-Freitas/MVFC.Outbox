# MVFC.Outbox.Wolverine

> 🇧🇷 [Leia em Português](README.pt-BR.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](../../LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)
[![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.Wolverine)](https://www.nuget.org/packages/MVFC.Outbox.Wolverine)
[![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.Wolverine)](https://www.nuget.org/packages/MVFC.Outbox.Wolverine)

[Main guide](../../README.md) · [Playground](../../playground/README.md)

Publishes Outbox messages through Wolverine's public inline senders and waits for confirmation (`IOutboxTransport`).

Supports .NET 10 and .NET 11.

```sh
dotnet add package MVFC.Outbox.Wolverine
```

Transport configuration is unchanged in 4.0.0. The Outbox uses one execution pipeline for every persistence provider and retries confirmation without resending the message in the same acquisition. A process crash can still cause redelivery: keep destination effects idempotent. See the [migration guide](../../README.md#upgrading-to-400).

## Configuration and usage

The examples use the application's services and variables: `services`, `configuration`, `connection`, `ct`, `order` and `topicId`. Register services before building the host. Resolve the publisher and database services in the same DI scope.

For GCP Pub/Sub, prefer [MVFC.Outbox.GcpPubSub](../MVFC.Outbox.GcpPubSub/README.md), which registers `WolverineOutboxTransport` and `GcpPubSubEndpointResolver` together.

```csharp
using MVFC.Outbox.Extensions;
using MVFC.Outbox.GcpPubSub;
using MVFC.Outbox.GcpPubSub.Extensions;
using MVFC.Outbox.PostgreSql;
using MVFC.Outbox.PostgreSql.Extensions;
using MVFC.Outbox.Transport;
using Microsoft.Extensions.DependencyInjection;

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

* **Why inline senders instead of Wolverine's durable store:** Wolverine's durable store would add a second persistence schema. Delivery tracking would then be separate from the numeric statuses, topic GUIDs and retention fields in `MVFC.Outbox`.

  The configured Outbox database therefore remains the only persistent queue. `WolverineOutboxTransport` waits for the public inline `ISender` (or `IWolverineOutboxSender` for project overrides). If the broker rejects the message, the record becomes `Error` so the Outbox can retry it.

* **Endpoint requirements:** configure both the runtime and the resolver to use `SendInline` endpoints. Durable endpoints that do not use inline sending are rejected.

* **Version-sensitive behavior:** in Wolverine 6.66, the internal inline sending agent can stop propagating failures after exhausting its retries. Waiting directly for the public sender lets these failures reach the Outbox.

  Review [WolverineOutboxTransport](WolverineOutboxTransport.cs) and rerun broker failure tests before upgrading Wolverine.

* **Propagated headers & telemetry:** custom `AttributesJson` entries are copied into `envelope.Headers`, followed by `outbox-message-id`, `outbox-topic-id`, `aggregate-id`, `aggregate-type` and `schema-version`, with `CorrelationId = message.Id`.

  Wolverine emits its own transport telemetry.

## Requirements

- An application targeting .NET 10 or .NET 11.

- A configured Wolverine host, an IOutboxEndpointResolver and inline senders that confirm delivery to the destinations. Use the GCP Pub/Sub package for the ready-made Pub/Sub integration.

- For development, the playground and integration tests, use the .NET 11 SDK specified in [global.json](../../global.json).

  To build the packages, also install .NET 10 targeting support. Keep Docker running. See the [playground guide](../../playground/README.md).

## Contributing

See [CONTRIBUTING.md](../../CONTRIBUTING.md) to set up the environment, run the Cake build and follow the test and coverage conventions. Dependency versions are defined in [Directory.Packages.props](../../Directory.Packages.props).

## License

Distributed under the **Apache License 2.0**. See [LICENSE](../../LICENSE) for all terms: permissions, redistribution conditions, and limits on warranty and liability.
