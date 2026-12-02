# MVFC.Outbox

> 🇧🇷 [Leia em Português](README.pt-BR.md)

[![CI](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Marcus-V-Freitas/MVFC.Outbox/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox/branch/main/graph/badge.svg)](https://codecov.io/gh/Marcus-V-Freitas/MVFC.Outbox)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)
![Platform](https://img.shields.io/badge/.NET-10%20%7C%2011-blue)

[Playground](./playground/README.md) · [Build & tests](./CONTRIBUTING.md)

Save the message in the same transaction as the business data. After commit, the Outbox sends it to **Pub/Sub** or a **typed C# handler**, based on the destination saved with the message.

| Call | Destination | Processed means |
|---|---|---|
| `publisher.For(message).To(topicId)` | Transport: initially GCP Pub/Sub through Wolverine (accepts one or more `topicIds`) | Broker accepted the publication |
| `publisher.For(message).ToHandler(routeId)` | Your DI-resolved `IOutboxHandler<T>` (accepts one or more `routeIds`) | Handler completed successfully |
| `publisher.ForEach(messages)` | A batch for either destination | Each message has its own outcome |

## Architecture overview

The application controls the business transaction. The library manages the Outbox record and each step of delivery. The configured Outbox database is the only persistent queue.

```mermaid
flowchart TB
    App[Application transaction] --> Core[MVFC.Outbox]
    Core --> Persistence[IOutboxPersistence]
    Persistence --> EF[EF staging and SQL worker operations]
    Persistence --> Driver[MongoDB Driver adapter]
    EF --> PG[PostgreSQL]
    EF --> MySQL[MySQL]
    EF --> MongoEF[MongoDB EF Core]
    Driver --> Mongo[(MongoDB)]
    MongoEF --> Mongo
    MongoEF --> Driver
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

Configure them in **your application's appsettings**. The host loads these settings and passes them to `AddOutbox`. The playground has its own [appsettings.json](./playground/MVFC.Outbox.Playground.PostgreSql/appsettings.postgres.json).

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

Equivalent environment variables when using the host's default configuration:

```text
ConnectionStrings__Application=...
Outbox__Topics__78214bd7-451a-4896-88be-08d7fcfdc32a=orders-created
Outbox__HandlerRoutes__a6d21ecc-9cd9-4486-8174-e7f3cae7acb8=order
```

## Can I use my own DbContext?

**Yes. Use your context to commit business data and Outbox messages in the same transaction.** Register it and use the provider overload with your context type:

```csharp
using MVFC.Outbox.EntityFrameworkCore.Extensions;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.PostgreSql.Extensions;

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
using MVFC.Outbox.Extensions;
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

With EF, `EnqueueAsync` returns `Staged`: the messages are prepared in the context. Call `SaveChangesAsync` and commit the transaction to save them. The worker uses a separate DI scope and only reads committed transactions.

Provider overloads without a context type use an Outbox-only context. They cannot save business data from another context in the same atomic operation.

## Which IDs should I use?

| Identity | Example | Defined by |
|---|---|---|
| `AggregateId` | `order.Id`, `invoice.Number`, `customer.Id` | `MapAggregate` selector; `Guid`, `string`, `long`, etc. |
| `AggregateType` / `MessageType` | `order` | Stable `MapAggregate` alias, independent of CLR assembly names |
| `MessageId` | `d3408a20-9b82-4c01-900f-b44f33b03e90` | Generated per message or supplied by `WithMessageIds` |
| `TopicId` / `RouteId` | GUIDs in the maps above | Application configuration, reused by messages |

```csharp
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Publishing;

outbox.MapAggregate<Order, Guid>(order => order.Id, "order");
outbox.MapAggregate<Invoice, string>(invoice => invoice.Number, "invoice");
outbox.MapAggregate<Customer, long>(customer => customer.Id, "customer");

await publisher.ForEach(orders)
    .ToHandler(routeId)
    .WithMessageIds(firstMessageId, secondMessageId)
    .EnqueueAsync(cancellationToken);
```

Provide one explicit ID for each generated message (`entities × destinations`). IDs must be nonempty and unique within the batch. Messages can share an `AggregateId`. A stable `MessageId` identifies a message when it is delivered again.

Enqueueing an ID that already exists does not insert or update it as an upsert.

## Multiple topics, project overrides, and custom attributes

`OutboxMessageBuilder` is immutable: each configuration call returns a new builder. Use `.To(...)` or `.ToHandler(...)` to choose one or more destination GUIDs (`params IEnumerable<Guid>`). Use `WithProjectId` and `WithAttributes` to set metadata for this operation:

```csharp
using MVFC.Outbox.Extensions;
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

Register `Handle<TMessage, THandler>()` after `MapAggregate` in the worker process. A producer can enqueue tasks without referencing the handler classes.

Each execution has its own DI scope and receives a typed message, `MessageId`, `RouteId`, aggregate metadata, `Attempt`, `ProjectId`, `Attributes` and `CancellationToken`.

Configure `UseGcpPubSub` and use `.To(topicId)` for broker publication. Use `.ToHandler(routeId)` for local execution. The numeric field `DestinationKind` saves this choice: `Transport = 0` or `Handler = 1`.

If a route or handler is missing, the local task receives a terminal error and is not sent to the broker.

`ProducerOnly()` stores work. `ConsumerProducer()` also runs the relay and cleanup. Google's `EmulatorOrProduction` selects the emulator with `PUBSUB_EMULATOR_HOST=localhost:8085`. Without that variable, it uses production with Application Default Credentials (ADC).

See the [Pub/Sub example](./playground/README.pubsub.md) and [MVFC.Outbox](./src/MVFC.Outbox/README.md) for a full handler example.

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

* Normally, `Pending` messages are selected before `Error` messages. Selection uses highest priority first, then oldest queue timestamp, then ID. In cycles reserved for retries, `Error` messages whose retry time has arrived are selected before `Pending`.

* Failures reset the queue timestamp and schedule another attempt. The delay grows exponentially, with a random variation (jitter) between 50% and 100% of the capped delay. Messages that reach `MaximumAttempts` remain available for backoffice action.

* Execution is **at least once**. Consumers and handlers must prevent duplicate effects using `MessageId` / `outbox-message-id`. The [sample handler](./playground/MVFC.Outbox.Playground.PostgreSql/ProcessOrderHandler.cs) commits its business effect and idempotency receipt together.

* MongoDB uses native TTL (`ExpiresAtUtc`, `expireAfterSeconds: 0`) for `Processed` records; SQL uses bounded worker cleanup.

## Execution hardening

All providers share the same reservation, delivery and confirmation flow. A reservation gives one worker ownership of a message at a time; its token and lease expiry protect state updates.

- **PostgreSQL and MySQL:** skip locked rows with `SKIP LOCKED` and update state without saving pending application entities.
- **MongoDB:** reserves each document atomically. With EF Core, publication uses the application's context; the worker uses the native Driver when the mapping allows it.
- **Custom mappings:** global filters and converters remain respected. Operation selection is automatic.

Before starting workers, apply schema initialization or migrations to include `ix_outbox_ready` and `ix_outbox_retry`. Priority orders available messages; concurrent workers may finish in a different order.

See the [package requirements](#packages-and-examples) and [execution guide](EXECUTION.md) for renewal, confirmation recovery, shutdown and mixed-version deployment. TTL and retention rules remain unchanged.

## Operations, defaults, and backoffice

Configure [OutboxOptions](src/MVFC.Outbox/Configuration/OutboxOptions.cs) in the `Outbox` section. `FailureClassifier` is configured only in C# code. The defaults below apply when you omit a property.

| Setting | Default | Effect |
|---|---|---|
| `Mode` | `ProducerOnly` | Publishes to storage. `ConsumerProducer` also starts dispatch and cleanup. |
| `Topics` | `{}` | Destination GUID → physical broker topic name. Only the GUID is persisted. |
| `HandlerRoutes` | `{}` | Destination GUID → stable aggregate alias registered with `MapAggregate`, such as `order`. |
| `EnableLeaseRenewal` | `true` | Automatically renews message reservations (leases). Disabling renewal keeps the same execution pipeline and bounds execution to the existing lease. |
| `LeaseRenewalInterval` | `null` | `null` uses one third of `LeaseDuration`; only renews reservations that have not expired. Ignored when renewal is disabled. |
| `ClockSkewTolerance` | `00:00:00` | Nonnegative margin for UTC clock differences; keep host clocks synchronized. Claims subtract the margin from the current time; writes by the reservation owner add it. |
| `ConfirmationRetryAttempts` | `3` | Maximum total attempts, including the first, to save the same result or recover a transient lease-renewal failure. Does not rerun the handler or wait after the final failed attempt. |
| `ShutdownDrainTimeout` | `00:00:20` | Maximum wait for running work to finish during shutdown. Set longer shutdown limits in the host and orchestrator. |
| `InfrastructureBackoffMax` | `00:00:30` | Maximum delay after infrastructure failures. The delay grows exponentially with random variation (jitter) and must be at least `PollInterval`. |
| `IdlePollMax` | `null` | `null` keeps a fixed interval between checks when idle. If set, limits that interval and must be at least `PollInterval`. |
| `CleanupBatchesPerCycle` | `1` | Maximum cleanup batches per SQL cycle; MongoDB keeps its current cleanup behavior. |
| `FailureClassifier` | `null` | Optional C# delegate selecting transient, permanent or uncertain execution failures; not JSON configuration. If it throws, logs the classifier error and keeps the original failure retryable. |
| `BatchSize` | `100` | Maximum messages reserved across all processing windows in a dispatch cycle. |
| `MaxDegreeOfParallelism` | `null` | Maximum concurrent operations per dispatcher; `null` uses `BatchSize`. Does not guarantee ordering or limit concurrency across replicas. |
| `ConfirmationTimeout` | `00:00:10` | Cooperative timeout for persisting the processing result; also reserves this margin within the lease. |
| `BacklogSamplingInterval` | `null` | Interval for measuring queued messages (backlog); `null` disables collection. Enable only one collector per shared database, including in `ProducerOnly` mode. |
| `MaximumEnqueueBatchSize` | `1000` | Maximum messages (`entities × destinations`) accepted in one enqueue request. |
| `MaximumPayloadBytes` | `1000000` | UTF-8 JSON payload bytes per message; broker metadata overhead is additional. |
| `MaximumAttempts` | `10` | Persisted failures, including the first failure, before automatic retries stop. The message remains available for backoffice. |
| `FreshBatchesBeforeRetry` | `4` | Cycles that prioritize new messages before one cycle that prioritizes retries. Only retries whose scheduled time has arrived are eligible. |
| `PollInterval` | `00:00:01` | Minimum delay when no work progresses; also the base delay after failures. Processing can continue immediately while making progress. |
| `LeaseDuration` | `00:02:00` | Duration of the exclusive message reservation. If abandoned, the message can be reserved again after it expires. |
| `PublishTimeout` | `00:00:30` | Cooperative broker publication timeout per message; does not cancel the worker token. |
| `HandlerTimeout` | `00:00:30` | Cooperative custom-handler timeout per message; does not cancel the worker token. |
| `InitialRetryDelay` | `00:00:05` | Initial delay window for retries; it grows exponentially. A random variation (jitter) selects 50% to 100% of this window. |
| `MaximumRetryDelay` | `00:15:00` | Upper bound for the exponential retry window, before jitter. |
| `ProcessedRetention` | `7.00:00:00` | Retention of successfully processed messages, measured from completion. Does not expire pending or failed messages. |
| `CleanupInterval` | `00:05:00` | Interval between worker cleanup sweeps for expired processed messages, across providers. |
| `CleanupBatchSize` | `1000` | Maximum records deleted per worker cleanup sweep. MongoDB native TTL runs independently of this limit. |

Counts and durations must be positive; nullable settings accept `null`. Use `hh:mm:ss` for durations and `d.hh:mm:ss` when including days. Set `MaximumRetryDelay` to at least `InitialRetryDelay`.

**Renewal disabled:** use `LeaseDuration > PublishTimeout + ConfirmationTimeout` and the equivalent margin for handlers. The heartbeat interval is ignored, but `ConfirmationTimeout + 2 × ClockSkewTolerance < LeaseDuration` still applies.

**Renewal enabled:** use `renewal interval + ConfirmationTimeout + 2 × ClockSkewTolerance < LeaseDuration`.

Timeouts depend on the operation honoring cancellation. They cannot force a handler or an operation to stop if it ignores its token.

This complete `appsettings` example matches the three playgrounds. It explicitly selects `ProducerOnly` and five concurrent operations; the library's default concurrency setting is `null`. Configure at least one topic or handler route. GUIDs must be nonempty and values must not be blank.

```json
{
  "Outbox": {
    "Mode": "ProducerOnly",
    "BatchSize": 100,
    "MaxDegreeOfParallelism": 5,
    "EnableLeaseRenewal": true,
    "LeaseRenewalInterval": null,
    "ClockSkewTolerance": "00:00:00",
    "ConfirmationRetryAttempts": 3,
    "ShutdownDrainTimeout": "00:00:20",
    "InfrastructureBackoffMax": "00:00:30",
    "IdlePollMax": null,
    "CleanupBatchesPerCycle": 1,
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

`Database` and `PubSub` in the playground configuration belong to provider configuration, not `OutboxOptions`. The Aspire AppHost configures worker mode and enables backlog sampling on one API per database.

To override any option with environment variables, replace `:` with `__`: for example, `Outbox__PublishTimeout=00:00:45` or `Outbox__Topics__78214bd7-451a-4896-88be-08d7fcfdc32a=orders-created`.

Use `OutboxAdministration` to inspect exhausted/failed messages and requeue them after fixing the root cause (protect any exposed endpoint with your application's authorization and audit controls):

```csharp
var errors = await administration.GetErrorsAsync(100, cancellationToken);
var requeued = await administration.RequeueAsync(messageId, cancellationToken);
```

### Schema provisioning order

1. Create the database and configure credentials.
2. Resolve `IOutboxSchemaInitializer` in a DI scope and call `InitializeAsync` in a single deployment step, with credentials that allow schema changes (DDL).
3. Deploy producers and `ConsumerProducer` relay replicas.

Each persistence package provides an `Add*OutboxSchema` helper to initialize the schema in a separate deployment task without starting a worker. See each provider README below for details and SQL/MongoDB migration examples.

## Core namespaces

| Namespace | Main types |
|---|---|
| `MVFC.Outbox.Aggregates` | `AggregateMapping`, `AggregateRegistry` |
| `MVFC.Outbox.Configuration` | `OutboxBuilder`, `OutboxOptions`, `OutboxMode` |
| `MVFC.Outbox.Extensions` | `AddOutbox`, `For`/`ForEach` extensions |
| `MVFC.Outbox.Publishing` | `IOutboxPublisher`, `OutboxMessageBuilder`, `OutboxReceipt`, `OutboxWriteState` |
| `MVFC.Outbox.Messages` | `OutboxMessage`, `OutboxStatus`, `OutboxDestinationKind` |
| `MVFC.Outbox.Handlers` | `IOutboxHandler<T>`, `OutboxHandlerContext<T>` |
| `MVFC.Outbox.Persistence` | `IOutboxPersistence`, `IOutboxSchemaInitializer` |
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

`PublishTimeout` and `HandlerTimeout` cancel only the message's token, independently of the worker's stopping token. A message timeout does not stop the worker. Before retrying a cancelled operation, its result must be saved with a valid lease.

During host shutdown, unconfirmed work remains recoverable after the lease expires.

The dispatcher stops reserving messages when the host token is cancelled. Each started operation keeps its execution slot until it finishes. Definitive results can still be confirmed using a separate token bounded by `ShutdownDrainTimeout`, including when renewal is disabled.

Completion still depends on the host's shutdown deadline and whether the process is forcibly terminated.

Cancellation is cooperative: handlers must pass the received token to their I/O operations. Wolverine's inline sender API cannot cancel a send that has already started, so the library waits for it to finish. Configure suitable timeouts in the transport client.

A timeout does not prove that an external effect failed or was rolled back. Use the stable message ID to make effects idempotent, so repeating a message does not repeat its effect. This is especially necessary when execution can outlast the lease.

## Upgrading to 4.0.0

The name **persistence** identifies the component that saves and reads Outbox records in your database. The previous execution path has been removed: all dispatchers now use the same scoped execution, lease handling, confirmation recovery and shutdown drain.

| Previous API | Version 4.0.0 |
|---|---|
| `IOutboxStore` | `IOutboxPersistence` |
| `IOutboxExecutionStore` | `IOutboxExecutionPersistence : IOutboxPersistence` |
| `MongoOutboxStore` | `MongoOutboxPersistence` |
| `EntityFrameworkOutboxStore<TContext>` | `EntityFrameworkOutboxPersistence<TContext>` |
| `UseStore<T>()` / `HasStore` | `UsePersistence<T>()` / `HasPersistence` |
| Direct dispatcher construction with a transport | Resolve from DI, or supply execution persistence and `IServiceScopeFactory` to the new constructor |

The built-in `UseMongoDB`, `UseMongoDBEntityFramework`, `UsePostgreSql` and `UseMySql` configuration methods keep their names. Custom providers use `UsePersistence<MyPersistence>()`. Implement `IOutboxExecutionPersistence` for automatic or manual dispatch, even if renewal is disabled: confirmation needs durable-state reads. Only `ProducerOnly` can use a provider implementing just `IOutboxPersistence`.

Recompile applications and custom providers; the public renames and constructor replacement break source and binary compatibility. No schema, serialized message, TTL or retention migration is needed. The metric name `outbox.store.operation.duration` remains stable; its `provider` tag reflects the renamed implementation classes, so update dashboards filtering those values. See the [package examples](src/MVFC.Outbox/README.md#custom-persistence-and-manual-dispatch) and [execution guide](EXECUTION.md#compatibility-and-verification).

Manual dispatch applies `ConfirmationRetryAttempts` and returns inconclusive confirmations as `LostLeases`; it no longer propagates the first confirmation exception from the removed execution path. Started work drains during cancellation, and definitive results can be confirmed before the drain deadline. Delivery remains at least once.

## Requirements

- An application targeting .NET 10 or .NET 11.

- One persistence provider: MongoDB Driver, MongoDB EF Core, PostgreSQL or MySQL. Custom providers must implement `IOutboxExecutionPersistence` to dispatch; `ProducerOnly` requires only `IOutboxPersistence`. Pub/Sub is required only for messaging destinations; custom handlers run within the application.

- For development, the playground and integration tests, use the .NET 11 SDK specified in [global.json](global.json).

  To build the packages, also install .NET 10 targeting support. CI installs only SDKs 10 and 11; the pinned tools use standard runtime roll-forward. Keep Docker running. See the [playground guide](playground/README.md) and [contribution setup](CONTRIBUTING.md).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) to set up the environment, run the Cake build and follow the test and coverage conventions. Dependency versions are defined in [Directory.Packages.props](Directory.Packages.props).

## License

Distributed under the **Apache License 2.0**. See [LICENSE](LICENSE) for all terms: permissions, redistribution conditions, and limits on warranty and liability.
