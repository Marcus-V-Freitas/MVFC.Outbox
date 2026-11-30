# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.1.1] - 2026-11-29

### Fixed

- Detached the affected EF Core outbox message after a failed versioned save, including infrastructure errors and cancellation, preventing a later operation in the same healthy context from accidentally persisting the failed transition. Concurrency conflicts still return failure; other exceptions propagate unchanged.

### Changed

- Reused `SaveVersionAsync` for lease claims and state transitions, incrementing the version exactly once per update attempt without changing public APIs or transactional staging.

### Added

- Added 57 real-provider regression cases across PostgreSQL, MySQL and MongoDB EF Core for failed-save isolation, cancellation, optimistic conflicts, version increments, unrelated tracked entities and recovery of partially completed claims. Reproduced unintended persistence on all three providers before applying the fix.

## [1.1.0] - 2026-11-29

### Added

- Added configurable dispatch concurrency (`MaxDegreeOfParallelism`), confirmation deadlines (`ConfirmationTimeout`), and optional shared-store backlog sampling (`BacklogSamplingInterval`).
- Added listener-based metrics and activities for enqueueing, processing, retries, timeouts, lost leases and store operations, plus backlog snapshots for MongoDB and EF Core providers.
- Added dispatcher reliability, cancellation, lease, telemetry and backlog regression tests; the complete Cake run passed 249 tests with 100% line and branch coverage across all eight library packages.
- Added orchestration benchmarks with preserved .NET 10 results and separate .NET 11 results, including execution commands and measurement limits.

### Changed

- Simplified dispatch into bounded processing windows with isolated operation scopes and serial result persistence, without manual locks or semaphores.
- Updated the Aspire playground with explicit producer/worker roles, backlog sampling and OpenTelemetry integration.
- Documented all 20 `OutboxOptions` properties with XML summaries, complete playground configuration and bilingual configuration references.
- Excluded the benchmark assembly and sources from coverage collection and Codecov without changing Cake.

### Fixed

- Reserved confirmation time within each message's remaining lease and continued confirming other completed operations after a persistence failure.
- Drained started operations before disposing their scopes during shutdown and checked cancellation before executing handlers or publications, preserving worker shutdown cancellation.
- Rejected unsupported custom-handler schema versions as terminal failures.

## [1.0.1] - 2026-11-29

### Changed

- Standardized the root and all eight package READMEs in English and Portuguese with language navigation, CI, Codecov, license and .NET compatibility badges, NuGet version and download badges, a package overview table, and explicit Requirements, Contributing and License sections with provider-specific prerequisites.
- Expanded repository conventions in `.editorconfig`, `.gitattributes` and `.gitignore` with formatting and code-style rules, automatic line-ending normalization, and Visual Studio, build and test artifact exclusions.

## [1.0.0] - 2026-11-29

### Added

- Added `MVFC.Outbox` for .NET 10 and .NET 11 with declarative DI builders (`AddOutbox`, `ProducerOnly`, `ConsumerProducer`, `MapAggregate`), transactional single and batch entity snapshot publication (`For`, `ForEach`), and an immutable `OutboxMessageBuilder` supporting multiple destinations (`To`, `ToHandler`), priority (`WithPriority`), explicit message IDs (`WithMessageIds`), per-publication project overrides (`WithProjectId`), and custom attributes (`WithAttributes`).
- Added typed transactional local handlers (`IOutboxHandler<T>`, `OutboxHandlerContext<T>`, `Handle<TMessage, THandler>`) with persisted `OutboxDestinationKind` (`Transport` / `Handler`), explicit `HandlerRoutes`, isolated DI scopes per execution, cooperative `HandlerTimeout` deadlines, and terminal failure handling without broker fallback.
- Added `OutboxWorker`, `OutboxDispatcher`, `RetryDelay`, and `OutboxAdministration` providing exclusive lease reservations, priority and fresh-first/retry-first scheduling, bounded exponential backoff with jitter, backoffice error inspection (`GetErrorsAsync`) and manual requeue (`RequeueAsync`), and processed-message retention cleanup.
- Added persistence providers: `MVFC.Outbox.EntityFrameworkCore` (shared EF Core model with optimistic concurrency `Version` token), `MVFC.Outbox.PostgreSql` (EF Core + Npgsql), `MVFC.Outbox.MySql` (Oracle MySQL EF Core), `MVFC.Outbox.MongoDB` (native MongoDB Driver with external `MongoOutboxSession` transaction enlistment, atomic `findOneAndUpdate` leases, and TTL index), and `MVFC.Outbox.MongoDB.EntityFrameworkCore` (EF Core CRUD with native driver schema and index initialization).
- Added `MVFC.Outbox.Wolverine` and `MVFC.Outbox.GcpPubSub` for confirmed broker publication through Wolverine's public inline senders, Google's native `EmulatorDetection`, per-publication project-scoped sending (`GcpPubSubOutboxSender`), and propagated `outbox-message-id`, `outbox-topic-id`, `aggregate-id`, `aggregate-type`, and `schema-version` headers.
- Added per-provider schema initialization (`IOutboxSchemaInitializer` and standalone `Add*OutboxSchema` helpers) creating missing Outbox tables/collections and repairing indexes without altering unrelated application tables.
- Added Aspire playground (`MVFC.Outbox.Playground.AppHost`), provider APIs and workers (`MongoDB`, `MongoDB.EntityFrameworkCore`, `PostgreSql`), push subscriber (`MVFC.Outbox.Playground.Subscriber`), unit and real-container integration tests, and bilingual English/Portuguese package READMEs.

[1.1.1]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v1.1.1
[1.1.0]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v1.1.0
[1.0.1]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v1.0.1
[1.0.0]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v1.0.0
