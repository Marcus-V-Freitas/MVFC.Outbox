# Aspire playground

[Português](README.pt-BR.md)

From the repository root, run the command below with the SDK specified in global.json and Docker running:

    dotnet run --project playground/MVFC.Outbox.Playground.AppHost

Open the dashboard URL printed by Aspire. Open **/scalar/v1** on **mongo-api**, **mongoef-api** or **postgres-api** to execute the examples. The AppHost uses MVFC.Aspire.Helpers for the Mongo replica set and Pub/Sub emulator.

## Resources

| Resource | Role |
| --- | --- |
| mongo-api / mongo-worker | [Native driver](MVFC.Outbox.Playground.MongoDB/Program.cs); shared Mongo database |
| mongoef-api / mongoef-worker | [Mongo EF Core](MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore/Program.cs); its own context and database |
| postgres-api / postgres-worker | [PostgreSQL EF Core](MVFC.Outbox.Playground.PostgreSql/Program.cs); application-owned context |
| pubsub | Emulator, three topics and push subscriptions |
| pubsub-subscriber | Last 100 deliveries in GET /messages |
| pubsub-ui | Inspect topics and subscriptions |
| mongo / postgres | Databases with persistent volumes |

There are **three application examples**, each with one Program for its provider. Aspire starts two instances of each application: an API with Outbox__Mode=ProducerOnly and a worker with Outbox__Mode=ConsumerProducer. Workers also expose HTTP routes because they run the same application.

Each worker uses the same execution pipeline for lease renewal, confirmation recovery and shutdown draining. The APIs only save messages in the business transaction. See the [execution guide](../EXECUTION.md) and [4.0.0 migration](../README.md#upgrading-to-400).

Send requests to the **-api** resources. Choose examples through the API; there is no command-line scenario selector.

```mermaid
flowchart LR
    Request[HTTP] --> API[Provider API]
    API -->|One transaction: entities + intents| Database[(Application database)]
    Database --> Worker[Provider worker]
    Worker --> PubSub[Pub/Sub emulator]
    PubSub --> Subscriber[Delivery observer]
    Worker --> Handler[ProcessOrderHandler]
    Handler -->|Business effect + receipt| Database
```

## Examples in each API

| Request | Demonstrates |
| --- | --- |
| POST /orders | For: Order to two topics and a handler; Customer to another topic |
| POST /orders/batch | ForEach: the same destinations in a batch, in one transaction |
| POST /customers | Another entity published independently |
| GET /orders | Orders, Processed and ProcessingCount |
| GET /outbox | Destination GUIDs, numeric statuses and attempts |

Use the request file for your API. Its address matches the fixed launch profile ports:

- [MongoDB](MVFC.Outbox.Playground.MongoDB/mongo.http): https://localhost:7201 (HTTP: 5201).

- [MongoDB EF Core](MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore/mongoef.http): https://localhost:7202 (HTTP: 5202).

- [PostgreSQL](MVFC.Outbox.Playground.PostgreSql/postgres.http): https://localhost:7203 (HTTP: 5203).

Aspire uses the APIs' https profile. Workers use dynamic ports to avoid conflicts. For local HTTPS, trust the development certificate with `dotnet dev-certs https --trust`.

Pause a worker in the dashboard and submit an order to its API. GET /outbox shows four pending Outbox records. Start the worker and watch their statuses become processed. GET /orders shows ProcessingCount = 1; the subscriber receives three broker messages.

The fourth record runs the local handler without going through Pub/Sub.

## Configuration

Files show only basic settings. Workers use five slots per instance and the library calculates leases. Technical overrides are optional under `Outbox:Advanced`; AppHost uses `Outbox__Advanced__BacklogSamplingInterval` to enable one collector per database. See the [reference](../README.md#operations-defaults-and-backoffice).

Topics live in **Outbox:Topics**: [Mongo](MVFC.Outbox.Playground.MongoDB/appsettings.mongo.json), [Mongo EF](MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore/appsettings.mongoef.json) and [PostgreSQL](MVFC.Outbox.Playground.PostgreSql/appsettings.postgres.json).

Configuration defines only GUID → physical topic:

| GUID | Topic |
| --- | --- |
| 78214bd7-451a-4896-88be-08d7fcfdc32a | orders-created |
| 3b914e8e-e144-4f70-a520-e7d30dbe5bca | orders-audited |
| cba725ac-b030-44f0-943a-0500131d3344 | customers-registered |

GUID **a6d21ecc-9cd9-4486-8174-e7f3cae7acb8** lives in Outbox:HandlerRoutes, mapped to alias order. It selects ProcessOrderHandler. Each enqueue creates an independent Outbox record. The same Order generates three records with the same AggregateId, AggregateType and payload.

The AppHost supplies connections, emulator address and process mode. Appsettings uses Google's **EmulatorOrProduction**; PUBSUB_EMULATOR_HOST selects the emulator. The AppHost creates topics and subscriptions. That is why AutoProvision is false in the applications.

For production deployment, create these resources through your infrastructure and supply production credentials.

The [AppHost](MVFC.Outbox.Playground.AppHost/AppHost.cs) defines resources and dependencies. Its [local configuration](MVFC.Outbox.Playground.AppHost/appsettings.json) contains the PostgreSQL demonstration credential.

Use .NET's environment variable convention to override application settings:

    Outbox__Topics__78214bd7-451a-4896-88be-08d7fcfdc32a=orders-created
    Outbox__PubSub__EmulatorDetection=EmulatorOrProduction

## Your context and handler

**Your application owns its DbContext.** The EF examples register ApplicationDbContext with AddDbContext, map business entities and call `model.AddOutboxTable()` (PostgreSQL) or `model.AddOutboxCollection()` (MongoDB EF Core). Each request prepares entities and messages in that context, calls SaveChangesAsync and commits them in the same transaction.

With the native driver, use MongoOutboxSession to explicitly associate the session with the Outbox.

ProcessOrderHandler updates the order and saves a receipt identified by MessageId in the same transaction. If the message is delivered again, it checks the receipt before applying the effect.

Delivery is at least once, so external effects such as HTTP calls need their own strategy to avoid duplicate effects (idempotency).

The playground creates the schema at startup, exposes inspection endpoints and keeps subscriber history in memory to simplify local use. Use schema migrations/deployment, authenticated operational endpoints and durable subscribers in production. Database volumes survive restarts.

The libraries support .NET 10 and .NET 11. Aspire executables target .NET 10 so each project has one unambiguous launch target.

## Where to find each part

Each API configures its own services and endpoints, without a shared provider abstraction:

| File | Responsibility |
|---|---|
| Program.cs | Startup order and route mapping |
| Extensions/PlaygroundInitializationExtensions.cs | Configuration, DI and local schema initialization |
| Endpoints/OrderEndpoints.cs | Single orders, batches and order queries |
| Endpoints/CustomerEndpoints.cs | Independent customer publication |
| Endpoints/OutboxEndpoints.cs | Queries for saved Outbox records |
| SampleModels.cs / Models | Example entities and HTTP contracts |
| ApplicationDbContext.cs | Application model in EF providers |
| ProcessOrderHandler.cs | Custom business effect and idempotency receipt |

PostgreSQL example: [initialization](MVFC.Outbox.Playground.PostgreSql/Extensions/PlaygroundInitializationExtensions.cs), [endpoints](MVFC.Outbox.Playground.PostgreSql/Endpoints/OrderEndpoints.cs), [context](MVFC.Outbox.Playground.PostgreSql/ApplicationDbContext.cs) and [handler](MVFC.Outbox.Playground.PostgreSql/ProcessOrderHandler.cs).

Mongo and Mongo EF follow the same structure. The subscriber similarly separates initialization and delivery endpoints.

Schema setup calls IOutboxSchemaInitializer through DI, without a separate executable. EnsureCreated simplifies local setup in the playground; use migrations for production.

Mongo EF splits its types under [Models](MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore/Models/Order.cs), one file per type; the other examples keep them in SampleModels.cs.
