# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [3.0.0] - 2026-11-30

### Compatibility

- Extension classes now use namespaces matching their `Extensions` folders. Import `MVFC.Outbox.Extensions` for `AddOutbox`, `For` and `ForEach`, and `<package>.Extensions` for provider and EF Core model extensions. Consuming applications must update imports and recompile; previously compiled callers reference the old public type names.
- Persisted messages, store contracts, public constructor signatures, configuration defaults, execution policies, schema, TTL and retention remain unchanged.

### Changed

- Split publication preparation, message mapping, dispatch admission, task completion and worker cycles into smaller methods, using internal context objects to reduce parameter lists.
- Separate message delivery, lease renewal and result confirmation into internal execution components, preserving cancellation, retry, lease ownership and scope-disposal behavior.
- Move EF Core properties and indexes, MongoDB BSON and index definitions, handler contexts and Wolverine envelopes into dedicated mapping classes.
- Extract all eight nested types into separate files: dispatch state and requests, worker state, confirmation context, prepared entities and test models/interceptor. Group internal processing components under `Dispatching`, `Execution` and `Workers`, with namespaces matching their folders.
- Separate configuration validation, dependency registration and Pub/Sub transport setup; organize extension classes in per-package folders.
- Standardize explicit private readonly fields with the `_` prefix, separate method stages with blank lines and expand inline control-flow blocks.
- Update application, playground, benchmark and test imports, plus English and Portuguese README examples and namespace tables.

### Validation

- `dotnet cake`: 409 tests passed on .NET 11, with no failures or skipped tests and 100% line and branch coverage in all eight library packages. The solution build passed for .NET 10 and .NET 11.
- An isolated .NET 10 test host passed 199 existing tests, including publication, dispatch, execution, handlers, configuration, transport and EF Core concurrency cases, without changing repository test targets or dependencies.

## [2.0.1] - 2026-11-30

### Fixed

- Isolated exceptions thrown by `FailureClassifier`: log the classifier failure and preserve the original execution failure with transient fallback, normal lease checks and persisted attempt limits.
- Ignore `LeaseRenewalInterval` when renewal is disabled, while preserving fixed-lease timeout, confirmation, clock-skew and other execution validations.
- Keep lease renewal recovery within `ConfirmationRetryAttempts`, with no extra attempt or retry delay after the limit is reached.
- Wait for both polling and maintenance to become idle before stopping the worker in SQL cleanup contract tests, avoiding cancellation during an unrelated MySQL SSL connection.

### Changed

- Documented explicit per-replica parallelism and idle polling recommendations. Defaults remain unchanged pending workload measurements.
- Replaced remaining `while (true)` test helpers with explicit wait conditions, preserving cancellation.

### Validation

- `dotnet cake`: 409 tests passed on .NET 11, with 100% line and branch coverage in all eight library packages. After the final test-helper edits, all 102 targeted execution and provider-contract tests also passed.

## [2.0.0] - 2026-11-30

### Compatibility

- This is a major release because stricter timing validation can reject previously accepted configurations, worker execution scheduling changes, and cancellation diagnostics use new error codes. Review lease/confirmation margins and update backoffice filters to accept both historical `TaskCanceledException` and new `ExecutionTimeout`/`ExecutionStopped` records. Existing records are not rewritten; no schema migration is required and `IOutboxStore` signatures remain unchanged.

### Added

- Added the optional `IOutboxExecutionStore` contract with fenced lease renewal and untracked reconciliation reads for all four built-in persistence providers, without changing the schema or existing `IOutboxStore` signatures.
- Added automatic per-acquisition heartbeat, bounded confirmation-only retries using fresh scopes, durable-state reconciliation after lost persistence responses, finite shutdown draining and configurable clock-skew margins.
- Added optional execution-failure classification, adaptive idle polling, bounded infrastructure backoff and a configurable SQL cleanup batch budget.
- Added deterministic execution/worker/configuration regressions and real-provider contracts for fencing, ABA, renewal, confirmation recovery, clock guards and frozen retention rules.
- Validated with `dotnet cake`: 397 tests passed on .NET 11, with 100% line and branch coverage in all eight library packages, preserving the existing coverage configuration.
- Added bilingual execution guides covering compatibility, mixed-version deployment, rollback, cancellation, idempotency, crash recovery and configuration limits.

### Changed

- Replaced the DI execution path's batch barrier with bounded sliding admission; execution, renewal and confirmation share one slot per message and independent contexts across messages.
- Preserved definitive execution results when cancellation is signaled after success or scope disposal fails. Timeout/cancellation error codes are now `ExecutionTimeout` and `ExecutionStopped`; neither proves that an external effect did not occur.
- Stopped admission on shutdown while allowing definitive confirmations with a separate drain budget. Noncooperative tasks retain their slots until actual completion, even after the host stops waiting.
- Preserved the legacy path for custom stores without execution capabilities and directly constructed dispatchers. No distributed locks, new dependencies, benchmark changes, telemetry initiative, schema changes, TTL changes or retention-policy changes are included.
- Retained MongoDB periodic cleanup and individual conditional persistence; removal of cleanup and bulk optimizations were not adopted without evidence of equivalent guarantees.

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

[3.0.0]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v3.0.0
[2.0.1]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v2.0.1
[2.0.0]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v2.0.0
[1.1.1]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v1.1.1
[1.1.0]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v1.1.0
[1.0.1]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v1.0.1
[1.0.0]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v1.0.0
