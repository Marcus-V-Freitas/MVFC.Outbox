# Execution, leases and shutdown

[Português](EXECUTION.pt-BR.md) · [Main README](README.md)

The built-in MongoDB Driver, MongoDB EF Core, PostgreSQL and MySQL persistence providers implement the required execution [IOutboxExecutionPersistence](src/MVFC.Outbox/Persistence/IOutboxExecutionPersistence.cs) contract. Every dispatcher uses a bounded sliding pipeline: a slot covers execution, heartbeat and confirmation. Completion of one message admits another without waiting for the slowest member of a batch. `BatchSize` remains the admission limit per dispatch call; `MaxDegreeOfParallelism` limits active slots per dispatcher, not across replicas. Reserve no more than available capacity. No database transaction remains open during external work.

```mermaid
flowchart LR
    A[Claim with new lease token] --> B[Execute with independent scope]
    B --> C[Renew while operation is active]
    C --> D[Preserve execution result]
    D --> E[Read durable state and confirm]
    E -->|Persistence failure| F[Reconcile in a fresh scope]
    F --> E
    E -->|Applied or ownership lost| G[Release pipeline slot]
```

Configuration in 5.0.0 separates basic settings from `Advanced`. Without an override, leases are calculated with a two-minute minimum and margins for execution, confirmation, clocks and an explicit heartbeat. Overrides remain subject to validation. Confirmation and renewal use their own recovery window (250 ms up to 2 s, exponential with 50–100% jitter); message retry delays do not change recovery. See the [migration guide](README.md#upgrading-to-500).

In 6.0.0, record fields are renamed and `ClaimedAtUtc` records acquisition without replacing the token, lease expiry or version. The execution protocol stays the same. Apply the [data migration](README.md#upgrading-to-600) before upgrading workers.

## Internal components

`OutboxWorker` runs one loop per execution slot and a separate maintenance loop. Each slot calls `OutboxDispatcher`, which reserves only the work it can start. A manual call enters the same dispatcher directly.

```mermaid
flowchart TB
    Worker[OutboxWorker] -->|One loop per slot| Dispatcher[OutboxDispatcher]
    Manual[Manual DispatchAsync] --> Dispatcher
    Worker -->|Independent maintenance loop| Cleanup[OutboxCleanup]
    Dispatcher -->|ClaimAsync in a fresh scope| Persistence[IOutboxExecutionPersistence]
    Dispatcher --> Execution[OutboxExecution]
    Execution --> Processor[OutboxMessageProcessor]
    Processor --> Delivery[OutboxDelivery]
    Delivery -->|Transport destination| Transport[IOutboxTransport]
    Delivery -->|Handler destination| Handlers[OutboxHandlerRegistry]
    Execution -. While delivery is active .-> Renewal[OutboxLeaseRenewal]
    Renewal -->|Renew or reconcile in fresh scopes| Persistence
    Execution -->|Execution result| Confirmation[OutboxConfirmation]
    Confirmation -->|Scope per persistence attempt| Persistence
    Cleanup -->|Expired processed messages only| Persistence
    Persistence --> Database[(Outbox database)]
```

- `OutboxExecution` owns the slot through delivery, renewal and confirmation. It separates the execution token from the shutdown drain token.
- `OutboxMessageProcessor` applies the cooperative deadline and classifies execution failures. `OutboxDelivery` selects the configured transport or typed handler and owns the delivery scope.
- `OutboxLeaseRenewal` maintains the current acquisition while delivery runs. Renewal finishes before confirmation starts; they do not write concurrently for the same acquisition.
- `OutboxConfirmation` saves the result and reconciles uncertain persistence responses. Each attempt uses a new scope and context.
- `ProcessingContext` shares options, clock, retry policy, logger and scope factory. Per-message mutable state stays in the execution and confirmation objects.

## Confirmation without reexecution

The execution result is produced once for the current acquisition. Confirmation retries do not call the transport or handler again.

```mermaid
sequenceDiagram
    participant E as OutboxExecution
    participant C as OutboxConfirmation
    participant P as IOutboxExecutionPersistence
    E->>C: ConfirmAsync(result, drainToken)
    loop Up to ConfirmationRetryAttempts while unresolved
        Note over C,P: New scope and ConfirmationTimeout for this attempt
        C->>P: ReadExecutionAsync(messageId)
        P-->>C: Durable state
        alt Result already committed or acquisition missing/replaced/expired
            C-->>E: Confirmed outcome or LostLeases
        else Current token and unexpired lease
            opt EnableLeaseRenewal
                C->>P: RenewAsync(id, leaseToken)
                P-->>C: Ownership result
            end
            opt Ownership valid, including successful renewal when enabled
                C->>P: CompleteAsync or FailAsync
                alt Write acknowledged
                    P-->>C: Applied
                    C-->>E: Published or Failed
                else False response, exception or lost response
                    C->>C: Wait before the next attempt, if any
                end
            end
        end
    end
    Note over E,C: Stop on a definitive outcome; exhausted unresolved attempts return LostLeases
```

An exception while reading, renewing or saving can lead to another persistence attempt. The next read can identify a write whose response was lost. If renewal returns `false`, that attempt does not save a result. Neither path reacquires or executes the message. Once a definitive outcome is found, confirmation stops; an unresolved exhausted budget returns `LostLeases`.

The slot is released only after the started execution and its owned resources finish. During shutdown, a definitive result may still be confirmed within `ShutdownDrainTimeout`; an uncertain cancelled execution is left for normal lease recovery. These rules also apply when renewal is disabled.

## Ownership and time

Every acquisition receives a new GUID, including reacquisition by the same process (ABA). Renewal, success and failure require the current token and an unexpired lease. Built-in PostgreSQL and MySQL reserve with `SKIP LOCKED` and perform conditional updates; MongoDB uses atomic document updates. All successful transitions increment `Version`. The generic EF adapter retains optimistic version checks for custom registrations and MongoDB mappings. Renewal and confirmation are serialized **within one acquisition**, using fresh persistence scopes, so a heartbeat cannot invalidate its own confirmation. A stale owner cannot overwrite a new acquisition. External effects are fenced only if the destination itself validates an appropriate token.

The `provider` metric tag contains the persistence implementation name. Dedicated relational and MongoDB EF implementations therefore change this tag value; update dashboards that filter the former shared EF name. Metric names and the execution protocol remain unchanged.

All four providers keep the existing caller-supplied UTC contract; this release does not introduce server-time SQL, schema migrations or different clock semantics between providers. Synchronize hosts using NTP. `ClockSkewTolerance` is a conservative bound: the dispatcher claims at `UTC now - tolerance` and renews/confirms at `UTC now + tolerance`. Its default is zero, preserving existing timestamps and requiring synchronized clocks. Tests exercise offsets of ±2 seconds with a 2-second guard. This is not protection against arbitrary skew, clock jumps, long process suspension or unbounded storage latency. Keep renewal and confirmation comfortably inside the lease margin. Timers and cancellation use the injected `TimeProvider`; elapsed local waits do not compare clocks from different pods.

`LeaseRenewalInterval` defaults to one third of `LeaseDuration`. With renewal enabled, validation requires a positive interval and `renewal interval + ConfirmationTimeout + 2 × ClockSkewTolerance < LeaseDuration`. With renewal disabled, the heartbeat interval is ignored. Publication/handler timeout plus confirmation margin must still fit within the lease, and `ConfirmationTimeout + 2 × ClockSkewTolerance < LeaseDuration` still applies. Clock tolerance cannot be negative. Custom providers that dispatch messages must implement `IOutboxExecutionPersistence`, including atomic renewal and fresh, untracked state reads. `ProducerOnly` can use just `IOutboxPersistence`. Disabling renewal keeps the same pipeline, confirmation recovery and shutdown drain; execution must fit within the existing lease. Resolve the dispatcher through `AddOutbox`; direct construction now also requires an `IServiceScopeFactory`.

## Results, retries and uncertainty

A returned success remains success if cancellation is signaled afterward. Cancellation during an incomplete operation is not proof that its external effect did not occur. `ExecutionTimeout` and `ExecutionStopped` distinguish timeout from execution cancellation; the acquisition coordinator additionally distinguishes host shutdown and ownership loss. These cancellation results are uncertain. A message's cancellation never cancels the host token.

Confirmation failure retries **only persistence**, at most `ConfirmationRetryAttempts` times, always using the same acquisition. Each attempt has `ConfirmationTimeout`, a fresh context, an ownership read and (when enabled) renewal before writing. A response lost after a successful commit is reconciled by reading durable state. `Processed` is never administratively requeued; for an error transition, reconciliation also checks failure count, code and the fixed next-attempt timestamp. A missing/changed/expired acquisition stops writes; an inconclusive outcome leaves lease recovery to the normal at-least-once policy. No generic guarantee can identify every intervening administrative operation without a durable transition receipt, which this release deliberately does not add. Reconciliation does not execute or reacquire the handler.

`RetryCount` counts persisted failures, not reservations, heartbeats or confirmation retries. A crash before execution, during execution or after an external effect leaves an unconfirmed acquisition recoverable after expiry. Crash-only recovery does not consume a failure attempt; repeated crashes may therefore keep recovering indefinitely. Distinguishing these boundaries atomically would require a new durable execution state, outside this schema-preserving release. Monitor repeated failures and use backoffice when intervention is necessary.

Delivery remains **at least once**: a process can die between the external effect and its persisted confirmation. Use the stable message ID as an idempotency key when the destination supports it. Broker acceptance confirms publication, not downstream consumption. A lease does not stop an old handler physically running after cancellation or ownership loss.

An optional `FailureClassifier` can be configured in C#:

```csharp
outbox.Options.FailureClassifier = exception => exception is InvalidDataException
    ? OutboxFailureKind.Permanent
    : OutboxFailureKind.Uncertain;
```

`null` preserves retryable execution exceptions. A permanent exception produces a terminal failure; uncertain exceptions retain at-least-once retry behavior. The delegate is code configuration, not an appsettings value. Storage admission/cleanup failures use bounded exponential backoff with jitter, do not consume message attempts and reset after a healthy cycle. Strict priority is intentional: sustained high-priority traffic can starve lower priorities. Fresh-first/retry-first rotation remains unchanged.

If the classifier throws, event `1005` logs that exception and the message ID, without adding the payload. Classification falls back to `Transient`, keeping the original execution error code. The normal confirmation flow still checks lease ownership and increments `RetryCount` only when the failure is saved. Attempt limits and cancellation rules still apply; another message can continue processing.

## Shutdown and resources

Shutdown stops admission and requests cooperative execution cancellation. Definitive results can still be confirmed with a separate drain token. Eligible operations renew until completion or `ShutdownDrainTimeout`. `OutboxWorker.StopAsync` bounds the host's wait by that timeout and the caller's shutdown token. Configure `HostOptions.ShutdownTimeout` and the orchestrator grace period above the drain budget (default 20 seconds).

A handler that ignores cancellation keeps its slot and owned scopes until it really ends. The host may stop waiting at the deadline; this does not kill the task. No replacement work is admitted into that occupied slot, and no unconfirmed operation is immediately rescheduled just because shutdown occurred. After draining expires, heartbeats end and leases recover normally. Disposal failures are observed and logged without replacing a definitive execution result. Application-wide service disposal/process termination can still interrupt outstanding resources; the library cannot force arbitrary managed code to stop safely.

The worker keeps independent slot loops, so even a handler that outlives several dispatch batches cannot block free slots. Maintenance runs in one additional bounded loop, independently of handlers. Execution, heartbeat and confirmation share the same slot count, with at most one persistence operation per slot at a time; the maintenance loop can add one database operation. Retry-first rotation applies per slot. Manual DispatchAsync calls retain the BatchSize admission budget. Size concurrency per replica against database pools and broker/API quotas. No locks, semaphores, distributed limiter, new dependency or fire-and-forget execution queue are introduced.

## Polling, retention and batching decisions

- Healthy cycles that processed work can continue immediately; cycles with no progress retain a minimum poll delay. `IdlePollMax = null` preserves fixed idle polling; a configured ceiling enables bounded exponential idle polling with jitter.
- Each slot polls independently. The default is five slots per instance, including when `MaxDegreeOfParallelism = null`; `Advanced.BatchSize` limits only manual dispatch. `Advanced.PollInterval` remains one second and `Advanced.IdlePollMax = null` keeps fixed polling. A higher idle ceiling reduces queries and may increase discovery latency. Size concurrency and polling for the database and replica count.
- SQL cleanup can execute up to `CleanupBatchesPerCycle` batches, stopping on a partial/empty batch or cancellation. The default remains one. MongoDB retains its previous periodic cleanup: redundancy was not established for all existing uses, including controlled-clock scenarios. Its native TTL, initialization, index and administrative cleanup are unchanged.
- **Only successfully confirmed `Processed` messages with expired `ExpiresAtUtc` are eligible for automatic removal.** Lease expiry, age, retry exhaustion and terminal failure do not authorize deletion. `ProcessedRetention` remains measured from persisted successful confirmation. Native MongoDB TTL is asynchronous; never rely on immediate physical deletion. There is no supported transition out of `Processed`.
- E12's bulk optimization is intentionally not adopted: no validated cross-provider strategy with individual fencing/reconciliation and fewer round-trips was established. Keep individual conditional writes and bounded concurrency; do not introduce a generic batch that weakens ownership guarantees.

## Compatibility and verification

Version 4.0.0 removes the previous execution path. Replace `IOutboxStore` with `IOutboxPersistence`, `IOutboxExecutionStore` with `IOutboxExecutionPersistence` and `UseStore<T>()` with `UsePersistence<T>()`. The execution interface inherits the persistence interface and is required for automatic or manual dispatch. `ConsumerProducer` rejects providers without it during registration; resolving a dispatcher in `ProducerOnly` also rejects persistence-only providers. Existing custom producers can continue staging without execution capabilities. Resolve `OutboxDispatcher` from DI; its direct constructor now requires execution persistence and a scope factory instead of a transport. Recompile consumers: these public renames and constructor changes intentionally break source and binary compatibility.

No fields, indexes, serialized values, TTL policies or retention rules change. Old and new built-in workers can share the same token/version schema, but old workers keep their original execution behavior. Deploy synchronized clocks and consistent tolerances. Rollback needs the previous application binaries, not a data migration. For historical rollback to 1.1.1, restore execution timeouts shorter than the lease because that version has no heartbeat or isolated confirmation recovery.

Regression coverage is implemented in [execution tests](tests/MVFC.Outbox.Tests/Unit/ExecutionHardeningTests.cs), [worker tests](tests/MVFC.Outbox.Tests/Unit/ExecutionWorkerTests.cs), [configuration tests](tests/MVFC.Outbox.Tests/Unit/ExecutionConfigurationTests.cs) and [four-provider contracts](tests/MVFC.Outbox.Tests/Integration/ExecutionLeaseContractTests.cs). Existing storage, EF failure-isolation, schema/TTL, transaction and playground tests remain part of `dotnet cake`. Check the run output and per-file coverage report for the actual validation result; test definitions alone are not execution evidence.

Validation for 4.0.0 on 2026-12-01: `dotnet cake` passed 413 tests on .NET 11, including real-provider integration and the Aspire playground. All eight library packages reached 100% line and branch coverage; the solution built for .NET 10 and .NET 11. The benchmark projects also built successfully. Cake, coverage filters, package versions, TTL behavior and historical benchmark results remain unchanged. Separate [current microbenchmark and PostgreSQL load results](benchmarks/README.md) measure the unified pipeline and concurrent worker processes with the Pub/Sub emulator. They do not establish managed-broker or cross-host production capacity; adding the benchmarks did not rerun the coverage suite.

Previous validation on 2026-11-30: dotnet cake passed 409 tests on .NET 11, including real-provider integration and the Aspire playground. All eight library packages reached 100% line and branch coverage. No coverage filters, thresholds, Cake tasks, TTL initializers or benchmark artifacts were changed.

Earlier major releases introduced stricter timing validation, the worker execution model and cancellation error codes; these requirements remain in 4.0.0. Review existing lease/confirmation budgets before upgrading; old configurations with a very small lease margin may now be rejected. If backoffice automation filters `TaskCanceledException`, accept both historical values and the new `ExecutionTimeout`/`ExecutionStopped` values. Existing persisted error codes are not rewritten. No data/schema migration is needed.

If rolling back the conditional-validation fix, restore a valid `LeaseRenewalInterval` or use `null`, even with renewal disabled: the earlier build still validates that unused interval and its lease margin.
