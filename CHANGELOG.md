# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [6.0.1] - 2026-12-22

### Changed

- Update Aspire and .NET package versions, including Aspire 17.0.2, .NET 10.0.16, .NET 11.0.1 and matching Entity Framework Core providers.
- Update playground and integration dependencies, including OpenTelemetry 1.22.0, MongoDB.Driver 3.14.2, Wolverine 7.4.0, Scalar.AspNetCore 3.6.0 and MVFC Aspire helpers 13.1.1.
- Add YamlDotNet 18.1.2 central package management support and separate framework-specific provider package declarations.

### Added

- Add Aspire AppHost configuration for the MVFC.Outbox playground project.

## [6.0.0] - 2026-12-03

### Compatibility

- Rename persisted/public fields: `TopicId` → `EventType`, `AttributesJson` → `Attributes`, `Attempts` → `RetryCount`, and `LastErrorCode` → `Error`. Recompile consumers and migrate existing records before starting version 6; do not mix 5.x and 6.x workers. See the [migration guide](README.md#upgrading-to-600).

### Added

- `ClaimedAtUtc`, written atomically during acquisition, preserved during renewal/completion and cleared on administrative requeue.
- Provider migration scripts in bilingual READMEs. Destination GUIDs, generic aggregate IDs, numeric statuses, attributes encoding and transport headers retain their existing meaning.
- `AddOutboxTable()` and `AddOutboxCollection()` wrap native EF mappings with `outbox` as the default name; `AddOutbox()` remains available for manual mapping.

### Changed

- Use explicit private readonly fields for primary-constructor dependencies across libraries, playgrounds, tests and load benchmarks, preserving constructor signatures and initialization behavior.
- Call source-generated logging methods as `ILogger` extensions, preserving event IDs, levels, messages and structured properties.

### Validation

- `dotnet cake`: 494 tests pass, including provider migrations and model mapping helpers; all eight packages retain 100% line and branch coverage. Both benchmark projects build without warnings; published results are unchanged.

## [5.0.0] - 2026-12-03

### Compatibility

- Default concurrency is five slots per instance, independent of `BatchSize`. Set `MaxDegreeOfParallelism` explicitly to retain an application's previous concurrency.
- Leases are calculated when omitted; explicit durations remain validated. Confirmation and renewal recovery use their own backoff, independent of message retry delays. See the [migration guide](README.md#upgrading-to-500).

### Added

- Optional `Outbox:Advanced` configuration and `OutboxAdvancedOptions` for technical overrides. Existing flat keys and C# properties share the same values; conflicting configuration paths fail startup.

### Changed

- Simplify all three playground configurations and document basic settings, calculated leases, advanced overrides and environment variables in English and Portuguese.

### Validation

- `dotnet cake`: 481 tests pass; all eight packages retain 100% line and branch coverage. .NET 10/11 builds without warnings. Cake, dependencies and coverage filters are unchanged.

## [4.1.0] - 2026-12-02

### Changed

- Optimize reservations and state updates across providers, preserving application transactions, custom mappings and global filters.
- Add ready/retry indexes. Apply schema initialization or migrations before starting workers. PostgreSQL requires 13+; MySQL requires 8.0+ with InnoDB.
- Use provider-specific metric tags for EF implementations; update dashboards that filter by the previous shared name.
- Simplify bilingual READMEs and align benchmark EditorConfig with source settings.

### Added

- Four-provider load benchmarks, raw results and per-stage metrics. Preserve historical .NET 10/11 results; benchmark projects remain outside Cake and test coverage.

### Validation

- `dotnet cake`: 432 tests pass, with 100% line and branch coverage across eight packages; .NET 10/11 builds without warnings.
- Confirm 36,000 messages across 36 load trials. All providers improve over the baseline; MongoDB scaling remains limited. See [results and limitations](benchmarks/README.md#results).

## [4.0.0] - 2026-12-01

### Compatibility

- Replace `IOutboxStore`, `IOutboxExecutionStore`, `MongoOutboxStore` and `EntityFrameworkOutboxStore<TContext>` with `IOutboxPersistence`, `IOutboxExecutionPersistence`, `MongoOutboxPersistence` and `EntityFrameworkOutboxPersistence<TContext>`. Rename custom registrations from `UseStore<T>()` / `HasStore` to `UsePersistence<T>()` / `HasPersistence`. Recompile consuming applications and custom providers; these public renames break source and binary compatibility.
- Remove the alternate execution path. `IOutboxExecutionPersistence` now extends `IOutboxPersistence` and is required for automatic or manual dispatch. `ConsumerProducer` rejects persistence-only providers during registration; `ProducerOnly` still supports them for publication. Resolving a dispatcher requires execution persistence even when renewal is disabled.
- Replace the public dispatcher constructor's transport parameter with `IServiceScopeFactory` and require execution persistence. Direct construction now uses the same execution scopes, lease handling, confirmation retries and shutdown draining as DI. Prefer resolving `OutboxDispatcher` from an application scope.
- Manual dispatch retries confirmation without rerunning the external operation. Exhausted or inconclusive confirmation returns `LostLeases` instead of propagating the first persistence exception from the removed path. Definitive results can be confirmed during shutdown within the drain budget.
- Built-in provider configuration methods, persisted messages, numeric statuses, schema, indexes, TTL, retention and option defaults remain unchanged. Keep the metric name `outbox.store.operation.duration`; update dashboards that filter its `provider` tag by renamed implementation classes.

### Changed

- Remove the worker's capability switch, batch fallback, inline cleanup and unused dispatch-total accounting. Use independent processing slots and a separate maintenance loop for every execution provider.
- Further separate publication preparation, message processing, renewal recovery and confirmation into focused internal components with shared dependency context and smaller methods. Keep the existing ownership, retry and resource-disposal rules.
- Replace vague persistence names across library code, benchmark infrastructure and tests. Keep historical benchmark result files unchanged and identify them as measurements predating this execution pipeline.
- Organize test indentation and use meaningful `Arg.Is` predicates; retain `Arg.Any` only in `DidNotReceive` assertions. Adapt four-provider reliability tests to real DI scopes and independent database contexts.
- Review bilingual main, package, execution, playground and benchmark documentation. Explain custom persistence, producer-only support, manual dispatch, cancellation and the 4.0.0 migration without removing existing sections, diagrams, badges or license details.
- Restrict CI setup, issue-template examples and documented requirements to .NET 10 and .NET 11. Enable standard runtime roll-forward for the pinned local tools, preserving their versions and the Cake build script.
- Standardize spacing between declarations and method stages, indentation and multiline control-flow blocks and enum members across implementations, playgrounds, benchmarks and tests. Keep automatic properties and their accessors inline.
- Prefer `var` with explicit constructor types (`new Type(...)`), preserve primary constructors and remove unused imports. Align scoped EditorConfig rules with these conventions without changing behavior or public contracts.

### Added

- Add regressions for custom persistence-only publication, rejection of unsupported automatic/manual execution, and confirmation-only retries with direct dispatcher construction and renewal disabled.
- Add bilingual execution diagrams showing internal component responsibilities and confirmation retries without reexecuting message delivery.

### Validation

- `dotnet cake`: 413 tests passed on .NET 11, with no failures or skipped tests and 100% line and branch coverage in all eight library packages. The solution build passed for .NET 10 and .NET 11 without changing Cake, coverage filters or package versions.
- The updated microbenchmark project also builds successfully. Historical .NET 10 and .NET 11 measurements remain unchanged; new runs are documented separately in 4.1.0.
- Repeat the complete Cake workflow in an isolated installation containing only .NET 10 and .NET 11 SDKs/runtimes: all 413 tests pass and all eight packages retain 100% line and branch coverage. The pinned coverage tool runs on .NET 10.
- The final code-style pass builds successfully with no warnings or errors. Constructor expansions preserve constructor binding, and whitespace edits preserve syntax. Tests and coverage were not rerun for these cosmetic changes; the coverage results above describe the preceding validation.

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

[6.0.1]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v6.0.1
[6.0.0]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v6.0.0
[5.0.0]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v5.0.0
[4.1.0]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v4.1.0
[4.0.0]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v4.0.0
[3.0.0]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v3.0.0
[2.0.1]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v2.0.1
[2.0.0]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v2.0.0
[1.1.1]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v1.1.1
[1.1.0]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v1.1.0
[1.0.1]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v1.0.1
[1.0.0]: https://github.com/Marcus-V-Freitas/MVFC.Outbox/releases/tag/v1.0.0
