# MVFC.Outbox

> 🇧🇷 [Leia em Português](README.pt-BR.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)

[Playground](./playground/README.md) · [Build & tests](./CONTRIBUTING.md)

Store a work intent in the same transaction as business data. After commit, route the message to **Pub/Sub** or a **typed C# handler**, according to its persisted destination.

| Call | Destination | Processed means |
|---|---|---|
| `publisher.For(message).To(topicId)` | Transport: initially GCP Pub/Sub through Wolverine (accepts one or more `topicIds`) | Broker accepted the publication |
| `publisher.For(message).ToHandler(routeId)` | Your DI-resolved `IOutboxHandler<T>` (accepts one or more `routeIds`) | Handler completed successfully |
| `publisher.ForEach(messages)` | A batch for either destination | Each message has its own outcome |

## Architecture overview

The application owns the business transaction; the library owns a small, explicit Outbox record and its delivery lifecycle. There is a single durable queue (the configured Outbox database).

```mermaid
flowchart TB
    App[Application transaction] --> Core[MVFC.Outbox]
    Core --> Store[IOutboxStore]
    Store --> EF[Shared EF adapter]
    Store --> Driver[MongoDB Driver adapter]
    EF --> PG[PostgreSQL]
    EF --> MySQL[MySQL]
    EF --> MongoEF[MongoDB EF Core]
    Driver --> Mongo[(MongoDB)]
    MongoEF --> Mongo
    Worker[OutboxWorker] --> Core
    Core --> Handler[Typed application handler]
    Core --> Transport[IOutboxTransport]
    Transport --> Wolverine[Wolverine inline sender]
    Wolverine --> PubSub[Google Pub/Sub]
    Schema[Application deployment / startup] --> Initializer[IOutboxSchemaInitializer]
    Initializer --> PG
    Initializer --> MySQL
    Initializer --> Mongo
```

## Where are topics and handlers configured?

In **your application's appsettings**, loaded by its host and passed to `AddOutbox`. The playground has its own [appsettings.json](./playground/MVFC.Outbox.Playground.PostgreSql/appsettings.postgres.json).

```json
{
  "ConnectionStrings": {
    "Application": "Host=localhost;Database=orders;Username=app;Password=development"
  },
  "Outbox": {
    "Mode": "ConsumerProducer",
    "Topics": {
      "78214bd7-451a-4896-88be-08d7fcfdc32a": "orders-created",
      "0731f902-dc82-4ab4-bbb7-13a1b49df2b5": "invoices-issued"
    },
    "HandlerRoutes": {
      "a6d21ecc-9cd9-4486-8174-e7f3cae7acb8": "order"
    }
  }
}
```

| Configuration | GUID key | Value | Persistence |
|---|---|---|---|
| `Outbox:Topics` | Logical topic identity | Physical Pub/Sub topic name | GUID only; physical name is resolved during publication |
| `Outbox:HandlerRoutes` | Local route identity | Stable `MapAggregate` alias, here `order` | GUID and alias are persisted; handler CLR type is not |

Equivalent standard-host environment settings:

```text
ConnectionStrings__Application=...
Outbox__Topics__78214bd7-451a-4896-88be-08d7fcfdc32a=orders-created
Outbox__HandlerRoutes__a6d21ecc-9cd9-4486-8174-e7f3cae7acb8=order
```

## Can I use my own DbContext?

**Yes. Use it to commit business data and Outbox together.** Register your context and select the generic provider overload:

```csharp
using MVFC.Outbox.DependencyInjection;

builder.Services.AddDbContext<MyAppContext>(db => db.UseNpgsql(connection));

builder.Services.AddOutbox(builder.Configuration, outbox =>
{
    outbox.ConsumerProducer()
        .MapAggregate<Order, Guid>(order => order.Id, "order")
        .UsePostgreSql<MyAppContext>(connection)
        .Handle<Order, OrderHandler>();
});

// In MyAppContext.OnModelCreating:
model.Entity<Order>().HasKey(order => order.Id);
model.AddOutbox().ToTable("outbox");
```

Executable example: [PlaygroundDbContext](./playground/MVFC.Outbox.Playground.PostgreSql/ApplicationDbContext.cs).

Use the **same scoped context** and commit:

```csharp
using MVFC.Outbox.Publishing;

var routeId = Guid.Parse("a6d21ecc-9cd9-4486-8174-e7f3cae7acb8");
var messageId = Guid.NewGuid();

database.Orders.Add(order);

await publisher.For(order)
    .ToHandler(routeId)
    .WithMessageIds(messageId)
    .EnqueueAsync(cancellationToken);

await database.SaveChangesAsync(cancellationToken); // business data + task
```

EF enqueue returns `Staged`. Without `SaveChangesAsync`/commit, the work is not committed. The worker uses a separate DI scope and only observes committed transactions. Non-generic provider overloads use an Outbox-only context; they cannot make writes in a different business context atomic.

## Which IDs should I use?

| Identity | Example | Defined by |
|---|---|---|
| `AggregateId` | `order.Id`, `invoice.Number`, `customer.Id` | `MapAggregate` selector; `Guid`, `string`, `long`, etc. |
| `AggregateType` / `MessageType` | `order` | Stable `MapAggregate` alias, independent of CLR assembly names |
| `MessageId` | `d3408a20-9b82-4c01-900f-b44f33b03e90` | Generated per message or supplied by `WithMessageIds` |
| `TopicId` / `RouteId` | GUIDs in the maps above | Application configuration, reused by messages |

```csharp
using MVFC.Outbox.Publishing;

outbox.MapAggregate<Order, Guid>(order => order.Id, "order");
outbox.MapAggregate<Invoice, string>(invoice => invoice.Number, "invoice");
outbox.MapAggregate<Customer, long>(customer => customer.Id, "customer");

await publisher.ForEach(orders)
    .ToHandler(routeId)
    .WithMessageIds(firstMessageId, secondMessageId)
    .EnqueueAsync(cancellationToken);
```

Explicit IDs must match the total number of generated messages (`entities × destinations`) and be nonempty/distinct within a batch. Multiple messages may share an `AggregateId`. Stable `MessageId` identifies redelivery; enqueueing an already persisted ID is not an upsert.

## Multiple topics, project overrides, and custom attributes

`OutboxMessageBuilder` is immutable. `.To(...)` and `.ToHandler(...)` accept one or more destination GUIDs (`params IEnumerable<Guid>`), and `WithProjectId` / `WithAttributes` customize metadata per operation:

```csharp
using MVFC.Outbox.Publishing;

// Publish the same entity to multiple topics with custom attributes and project override.
await publisher.For(order)
    .To(ordersCreatedTopicId, ordersAuditedTopicId)
    .WithProjectId("billing-project")
    .WithAttributes(new Dictionary<string, string>
    {
        ["source"] = "checkout",
        ["trace-id"] = "trace-123"
    })
    .WithPriority(1)
    .EnqueueAsync(cancellationToken);
```

* `WithAttributes` copies the dictionary at call time; later caller mutations do not change the builder. `WithAttributes(null)` clears custom attributes and `WithProjectId(null)` restores default routing.
* Attribute keys must be nonempty, values cannot be `null`, and library metadata keys cannot be overwritten: `outbox-message-id`, `outbox-topic-id`, `aggregate-id`, `aggregate-type`, `schema-version`.
* `WithProjectId` overrides the destination GCP project while still resolving the topic name from `Outbox:Topics[GUID]`, using the same configured credentials/emulator. Handlers also receive `context.ProjectId` and `context.Attributes`.

## Handler or Pub/Sub

Register `Handle<TMessage, THandler>()` after `MapAggregate` in the worker process. A producer can enqueue tasks without referencing handler implementations. Each execution receives a typed message, `MessageId`, `RouteId`, aggregate metadata, `Attempt`, `ProjectId`, `Attributes` and `CancellationToken` in its own DI scope.

Configure `UseGcpPubSub` and use `.To(topicId)` for broker publication. Use `.ToHandler(routeId)` for local execution. Numeric `DestinationKind` (`Transport = 0`, `Handler = 1`) persists that decision: a missing route or handler parks a local task as a terminal error, never redirecting it to the broker.

`ProducerOnly()` stores work. `ConsumerProducer()` also runs the relay and cleanup. Google's `EmulatorOrProduction` uses `PUBSUB_EMULATOR_HOST=localhost:8085`, otherwise production ADC. See the [Pub/Sub example](./playground/README.pubsub.md) and [MVFC.Outbox](./src/MVFC.Outbox/README.md) for a full handler example.

## Delivery, state lifecycle, and retention

```mermaid
stateDiagram-v2
    [*] --> Pending: application commit
    Pending --> Pending: lease reserved / recovered
    Pending --> Processed: destination succeeds + valid lease
    Pending --> Error: publication fails
    Error --> Error: due retry fails / attempts increase
    Error --> Processed: due retry succeeds
    Error --> Pending: manual requeue
    Processed --> [*]: retention expires
```

* Numeric statuses: `Pending = 0`, `Error = 1`, `Processed = 2`.
* Normally `Pending` precedes `Error`, ordered by priority descending, queue time ascending and ID. On reserved retry cycles, eligible `Error` records precede `Pending`.
* Failures reset queue time and schedule a future attempt with exponential jitter (50%–100% of the bounded delay). Exhausted messages (`MaximumAttempts`) remain available for backoffice intervention.
* Execution is **at least once**. Consumers and handlers must deduplicate using `MessageId` / `outbox-message-id`. The [sample handler](./playground/MVFC.Outbox.Playground.PostgreSql/ProcessOrderHandler.cs) commits its business effect and idempotency receipt together.
* MongoDB uses native TTL (`ExpiresAtUtc`, `expireAfterSeconds: 0`) for `Processed` records; SQL uses bounded worker cleanup.

## Operations, defaults, and backoffice

All 20 properties of [OutboxOptions](src/MVFC.Outbox/Configuration/OutboxOptions.cs) bind from the `Outbox` configuration section. The defaults below apply when a property is omitted.

| Setting | Default | Effect |
|---|---|---|
| `Mode` | `ProducerOnly` | Publishes to storage. `ConsumerProducer` also starts dispatch and cleanup. |
| `Topics` | `{}` | Destination GUID → physical broker topic name. Only the GUID is persisted. |
| `HandlerRoutes` | `{}` | Destination GUID → stable aggregate alias registered with `MapAggregate`, such as `order`. |
| `BatchSize` | `100` | Maximum messages reserved across all processing windows in a dispatch cycle. |
| `MaxDegreeOfParallelism` | `null` | Maximum concurrent operations per dispatcher; `null` uses `BatchSize`. Does not guarantee ordering or limit concurrency across replicas. |
| `ConfirmationTimeout` | `00:00:10` | Cooperative timeout for persisting the processing result; also reserves this margin within the lease. |
| `BacklogSamplingInterval` | `null` | Backlog snapshot collection interval; `null` disables collection. Enable only one collector per shared store, including in `ProducerOnly` mode. |
| `MaximumEnqueueBatchSize` | `1000` | Maximum messages (`entities × destinations`) accepted in one enqueue request. |
| `MaximumPayloadBytes` | `1000000` | UTF-8 JSON payload bytes per message; broker metadata overhead is additional. |
| `MaximumAttempts` | `10` | Persisted failures, including the first failure, before automatic retries stop. The message remains available for backoffice. |
| `FreshBatchesBeforeRetry` | `4` | Fresh-first cycles before one retry-first cycle; retries must still be due. |
| `PollInterval` | `00:00:01` | Delay between worker cycles, including failed cycles. |
| `LeaseDuration` | `00:02:00` | Exclusive reservation duration. An abandoned reservation becomes eligible again after expiration. |
| `PublishTimeout` | `00:00:30` | Cooperative broker publication timeout per message; does not cancel the worker token. |
| `HandlerTimeout` | `00:00:30` | Cooperative custom-handler timeout per message; does not cancel the worker token. |
| `InitialRetryDelay` | `00:00:05` | Initial exponential retry window. Jitter selects a delay between 50% and 100% of the window. |
| `MaximumRetryDelay` | `00:15:00` | Upper bound for the exponential retry window, before jitter. |
| `ProcessedRetention` | `7.00:00:00` | Retention of successfully processed messages, measured from completion. Does not expire pending or failed messages. |
| `CleanupInterval` | `00:05:00` | Interval between worker cleanup sweeps for expired processed messages, across providers. |
| `CleanupBatchSize` | `1000` | Maximum records deleted per worker cleanup sweep. MongoDB native TTL runs independently of this limit. |

Counts and durations must be positive; nullable settings may be `null`. Use `hh:mm:ss` for durations and `d.hh:mm:ss` for days. `MaximumRetryDelay` must be at least `InitialRetryDelay`. Configure `LeaseDuration > PublishTimeout + ConfirmationTimeout`; when handler routes exist, also require `LeaseDuration > HandlerTimeout + ConfirmationTimeout`. Timeouts rely on the operation honoring cancellation; they cannot forcibly interrupt a handler or an in-flight operation that ignores its token.

Complete `appsettings` example, matching the three playgrounds: `ProducerOnly` and five concurrent operations are explicit choices here; the library default for concurrency is `null`. At least one topic or handler route is required, with nonempty GUIDs and nonblank values.

```json
{
  "Outbox": {
    "Mode": "ProducerOnly",
    "BatchSize": 100,
    "MaxDegreeOfParallelism": 5,
    "ConfirmationTimeout": "00:00:10",
    "BacklogSamplingInterval": null,
    "MaximumEnqueueBatchSize": 1000,
    "MaximumPayloadBytes": 1000000,
    "MaximumAttempts": 10,
    "FreshBatchesBeforeRetry": 4,
    "PollInterval": "00:00:01",
    "LeaseDuration": "00:02:00",
    "PublishTimeout": "00:00:30",
    "HandlerTimeout": "00:00:30",
    "InitialRetryDelay": "00:00:05",
    "MaximumRetryDelay": "00:15:00",
    "ProcessedRetention": "7.00:00:00",
    "CleanupInterval": "00:05:00",
    "CleanupBatchSize": 1000,
    "Topics": {
      "78214bd7-451a-4896-88be-08d7fcfdc32a": "orders-created",
      "3b914e8e-e144-4f70-a520-e7d30dbe5bca": "orders-audited",
      "cba725ac-b030-44f0-943a-0500131d3344": "customers-registered"
    },
    "HandlerRoutes": {
      "a6d21ecc-9cd9-4486-8174-e7f3cae7acb8": "order"
    },
    "PubSub": {
      "ProjectId": "outbox-playground",
      "EmulatorDetection": "EmulatorOrProduction",
      "AutoProvision": false
    }
  }
}
```

`Database` and `PubSub` in the playground configuration belong to provider configuration, not `OutboxOptions`. The Aspire AppHost configures worker mode and enables backlog sampling on one API per store. To override any option with environment variables, replace `:` with `__`: for example, `Outbox__PublishTimeout=00:00:45` or `Outbox__Topics__78214bd7-451a-4896-88be-08d7fcfdc32a=orders-created`.

Use `OutboxAdministration` to inspect exhausted/failed messages and requeue them after fixing the root cause (protect any exposed endpoint with your application's authorization and audit controls):

```csharp
var errors = await administration.GetErrorsAsync(100, cancellationToken);
var requeued = await administration.RequeueAsync(messageId, cancellationToken);
```

### Schema provisioning order

1. Create the database and configure credentials.
2. Resolve `IOutboxSchemaInitializer` in a DI scope and call `InitializeAsync` as a single deployment step (using a DDL-capable identity).
3. Deploy producers and `ConsumerProducer` relay replicas.

Each persistence package provides a standalone `Add*OutboxSchema` helper for dedicated deployment tasks without starting a worker; see each provider README below for details and SQL/MongoDB migration snippets.

## Core namespaces

| Namespace | Main types |
|---|---|
| `MVFC.Outbox.Aggregates` | `AggregateMapping`, `AggregateRegistry` |
| `MVFC.Outbox.Configuration` | `OutboxBuilder`, `OutboxOptions`, `OutboxMode` |
| `MVFC.Outbox.DependencyInjection` | `AddOutbox` extension |
| `MVFC.Outbox.Publishing` | `IOutboxPublisher`, `For`/`ForEach`, `OutboxMessageBuilder`, `OutboxReceipt`, `OutboxWriteState` |
| `MVFC.Outbox.Messages` | `OutboxMessage`, `OutboxStatus`, `OutboxDestinationKind` |
| `MVFC.Outbox.Handlers` | `IOutboxHandler<T>`, `OutboxHandlerContext<T>` |
| `MVFC.Outbox.Persistence` | `IOutboxStore`, `IOutboxSchemaInitializer` |
| `MVFC.Outbox.Processing` | `OutboxDispatcher`, `OutboxWorker`, `OutboxAdministration`, `RetryDelay` |
| `MVFC.Outbox.Transport` | `IOutboxTransport` |
| `MVFC.Outbox.Diagnostics` | Internal generated logging declarations |

## Start locally

```sh
dotnet run --project playground/MVFC.Outbox.Playground.AppHost
```

The Aspire dashboard starts MongoDB, PostgreSQL, Pub/Sub, three provider APIs and their workers. Each API exposes single, batch and custom handler examples in `/scalar/v1`. [Playground guide](./playground/README.md).
.NET 10/11 · [Build/tests](./CONTRIBUTING.md) · [Apache-2.0](./LICENSE)

## Packages and examples

Each package documents its configuration, schema initialization, migrations, examples and limits:

| Package | Version | Downloads |
| --- | --- | --- |
| [MVFC.Outbox](src/MVFC.Outbox/README.md) | [![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox)](https://www.nuget.org/packages/MVFC.Outbox) | [![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox)](https://www.nuget.org/packages/MVFC.Outbox) |
| [MVFC.Outbox.EntityFrameworkCore](src/MVFC.Outbox.EntityFrameworkCore/README.md) | [![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.EntityFrameworkCore) | [![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.EntityFrameworkCore) |
| [MVFC.Outbox.MongoDB](src/MVFC.Outbox.MongoDB/README.md) | [![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.MongoDB)](https://www.nuget.org/packages/MVFC.Outbox.MongoDB) | [![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.MongoDB)](https://www.nuget.org/packages/MVFC.Outbox.MongoDB) |
| [MVFC.Outbox.MongoDB.EntityFrameworkCore](src/MVFC.Outbox.MongoDB.EntityFrameworkCore/README.md) | [![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.MongoDB.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.MongoDB.EntityFrameworkCore) | [![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.MongoDB.EntityFrameworkCore)](https://www.nuget.org/packages/MVFC.Outbox.MongoDB.EntityFrameworkCore) |
| [MVFC.Outbox.PostgreSql](src/MVFC.Outbox.PostgreSql/README.md) | [![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.PostgreSql)](https://www.nuget.org/packages/MVFC.Outbox.PostgreSql) | [![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.PostgreSql)](https://www.nuget.org/packages/MVFC.Outbox.PostgreSql) |
| [MVFC.Outbox.MySql](src/MVFC.Outbox.MySql/README.md) | [![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.MySql)](https://www.nuget.org/packages/MVFC.Outbox.MySql) | [![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.MySql)](https://www.nuget.org/packages/MVFC.Outbox.MySql) |
| [MVFC.Outbox.GcpPubSub](src/MVFC.Outbox.GcpPubSub/README.md) | [![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.GcpPubSub)](https://www.nuget.org/packages/MVFC.Outbox.GcpPubSub) | [![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.GcpPubSub)](https://www.nuget.org/packages/MVFC.Outbox.GcpPubSub) |
| [MVFC.Outbox.Wolverine](src/MVFC.Outbox.Wolverine/README.md) | [![NuGet Version](https://img.shields.io/nuget/v/MVFC.Outbox.Wolverine)](https://www.nuget.org/packages/MVFC.Outbox.Wolverine) | [![NuGet Downloads](https://img.shields.io/nuget/dt/MVFC.Outbox.Wolverine)](https://www.nuget.org/packages/MVFC.Outbox.Wolverine) |

## Timeouts and shutdown

`PublishTimeout` and `HandlerTimeout` cancel the per-message token, independently of the worker's stopping token. An individual timeout does not stop the worker. A cancelled operation can be retried only after its outcome is recorded with a valid lease; host shutdown leaves unconfirmed work recoverable after lease expiration.

The dispatcher awaits all operations already started before leaving the processing window, including when shutdown interrupts result confirmation. New reservations stop when the host token is cancelled. The host's shutdown budget and forced process termination remain external limits on graceful completion.

Cancellation is cooperative: handlers must pass the supplied token to their I/O operations. Wolverine's inline sender API does not expose cancellation for an already-started send, so the library awaits its actual completion; configure appropriate timeouts in the underlying client. A timeout does not prove that an external effect failed or was rolled back. Keep effects idempotent using the stable message ID, especially when execution can exceed the lease.

## Requirements

- A consumer application targeting .NET 10 or .NET 11.
- One persistence provider: MongoDB Driver, MongoDB EF Core, PostgreSQL or MySQL. Pub/Sub is required only for messaging destinations; custom handlers run within the application.
- For development, the playground or integration tests: the .NET 11 SDK selected by [global.json](global.json), .NET 10 targeting support to build the packages, and Docker running. See the [playground guide](playground/README.md).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) to prepare the environment, run the Cake build and follow the testing and coverage conventions. Dependency versions are centralized in [Directory.Packages.props](Directory.Packages.props).

## License

Distributed under the **Apache License 2.0**. See [LICENSE](LICENSE) for the complete terms, including permissions, redistribution conditions, and warranty and liability limitations.
