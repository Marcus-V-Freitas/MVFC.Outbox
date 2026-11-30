# MVFC.Outbox.Wolverine

[Português](README.pt-BR.md) · [Main guide](../../README.md) · [Playground](../../playground/README.md) · [Apache-2.0](../../LICENSE)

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
