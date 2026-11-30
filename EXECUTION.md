# Execution, leases and shutdown

[Português](EXECUTION.pt-BR.md) · [Main README](README.md)

The built-in MongoDB Driver, MongoDB EF Core, PostgreSQL and MySQL stores implement the optional [IOutboxExecutionStore](src/MVFC.Outbox/Persistence/IOutboxExecutionStore.cs) contract. The DI-created dispatcher uses a bounded sliding pipeline: a slot covers execution, heartbeat and confirmation. Completion of one message admits another without waiting for the slowest member of a batch. `BatchSize` remains the admission limit per dispatch call; `MaxDegreeOfParallelism` limits active slots per dispatcher, not across replicas. Reserve no more than available capacity. No database transaction remains open during external work.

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

## Ownership and time

Every acquisition receives a new GUID, including reacquisition by the same process (ABA). Renewal, success and failure require the current token and an unexpired lease. EF Core also uses optimistic `Version`; native MongoDB uses conditional atomic updates. Renewal and confirmation are serialized **within one acquisition**, using fresh persistence scopes, so a heartbeat cannot invalidate its own confirmation. A stale owner cannot overwrite a new acquisition. External effects are fenced only if the destination itself validates an appropriate token.

All four providers keep the existing caller-supplied UTC contract; this release does not introduce server-time SQL, schema migrations or different clock semantics between providers. Synchronize hosts using NTP. `ClockSkewTolerance` is a conservative bound: the dispatcher claims at `UTC now - tolerance` and renews/confirms at `UTC now + tolerance`. Its default is zero, preserving existing timestamps and requiring synchronized clocks. Tests exercise offsets of ±2 seconds with a 2-second guard. This is not protection against arbitrary skew, clock jumps, long process suspension or unbounded storage latency. Keep renewal and confirmation comfortably inside the lease margin. Timers and cancellation use the injected `TimeProvider`; elapsed local waits do not compare clocks from different pods.

`LeaseRenewalInterval` defaults to one third of `LeaseDuration`. With renewal enabled, validation requires a positive interval and `renewal interval + ConfirmationTimeout + 2 × ClockSkewTolerance < LeaseDuration`. With renewal disabled, the heartbeat interval is ignored. Publication/handler timeout plus confirmation margin must still fit within the lease, and `ConfirmationTimeout + 2 × ClockSkewTolerance < LeaseDuration` still applies. Clock tolerance cannot be negative. Custom stores without the optional execution contract retain the legacy path and lease-bounded execution; adopting the interface requires atomic renewal and fresh, untracked state reads. Directly constructed dispatchers without a scope factory also retain the legacy path. Use `AddOutbox` to enable the complete execution pipeline.

## Results, retries and uncertainty

A returned success remains success if cancellation is signaled afterward. Cancellation during an incomplete operation is not proof that its external effect did not occur. `ExecutionTimeout` and `ExecutionStopped` distinguish timeout from execution cancellation; the acquisition coordinator additionally distinguishes host shutdown and ownership loss. These cancellation results are uncertain. A message's cancellation never cancels the host token.

Confirmation failure retries **only persistence**, at most `ConfirmationRetryAttempts` times, always using the same acquisition. Each attempt has `ConfirmationTimeout`, a fresh context, an ownership read and (when enabled) renewal before writing. A response lost after a successful commit is reconciled by reading durable state. `Processed` is never administratively requeued; for an error transition, reconciliation also checks failure count, code and the fixed next-attempt timestamp. A missing/changed/expired acquisition stops writes; an inconclusive outcome leaves lease recovery to the normal at-least-once policy. No generic guarantee can identify every intervening administrative operation without a durable transition receipt, which this release deliberately does not add. Reconciliation does not execute or reacquire the handler.

`Attempts` counts persisted failures, not reservations, heartbeats or confirmation retries. A crash before execution, during execution or after an external effect leaves an unconfirmed acquisition recoverable after expiry. Crash-only recovery does not consume a failure attempt; repeated crashes may therefore keep recovering indefinitely. Distinguishing these boundaries atomically would require a new durable execution state, outside this schema-preserving release. Monitor repeated failures and use backoffice when intervention is necessary.

Delivery remains **at least once**: a process can die between the external effect and its persisted confirmation. Use the stable message ID as an idempotency key when the destination supports it. Broker acceptance confirms publication, not downstream consumption. A lease does not stop an old handler physically running after cancellation or ownership loss.

An optional `FailureClassifier` can be configured in C#:

```csharp
outbox.Options.FailureClassifier = exception => exception is InvalidDataException
    ? OutboxFailureKind.Permanent
    : OutboxFailureKind.Uncertain;
```

`null` preserves retryable execution exceptions. A permanent exception produces a terminal failure; uncertain exceptions retain at-least-once retry behavior. The delegate is code configuration, not an appsettings value. Storage admission/cleanup failures use bounded exponential backoff with jitter, do not consume message attempts and reset after a healthy cycle. Strict priority is intentional: sustained high-priority traffic can starve lower priorities. Fresh-first/retry-first rotation remains unchanged.

If the classifier throws, event `1005` logs that exception and the message ID, without adding the payload. Classification falls back to `Transient`, keeping the original execution error code. The normal confirmation flow still checks lease ownership and increments `Attempts` only when the failure is saved. Attempt limits and cancellation rules still apply; another message can continue processing.

## Shutdown and resources

Shutdown stops admission and requests cooperative execution cancellation. Definitive results can still be confirmed with a separate drain token. Eligible operations renew until completion or `ShutdownDrainTimeout`. `OutboxWorker.StopAsync` bounds the host's wait by that timeout and the caller's shutdown token. Configure `HostOptions.ShutdownTimeout` and the orchestrator grace period above the drain budget (default 20 seconds).

A handler that ignores cancellation keeps its slot and owned scopes until it really ends. The host may stop waiting at the deadline; this does not kill the task. No replacement work is admitted into that occupied slot, and no unconfirmed operation is immediately rescheduled just because shutdown occurred. After draining expires, heartbeats end and leases recover normally. Disposal failures are observed and logged without replacing a definitive execution result. Application-wide service disposal/process termination can still interrupt outstanding resources; the library cannot force arbitrary managed code to stop safely.

The worker keeps independent slot loops, so even a handler that outlives several dispatch batches cannot block free slots. Maintenance runs in one additional bounded loop, independently of handlers. Execution, heartbeat and confirmation share the same slot count, with at most one persistence operation per slot at a time; the maintenance loop can add one database operation. Retry-first rotation applies per slot. Manual DispatchAsync calls retain the BatchSize admission budget. Size concurrency per replica against database pools and broker/API quotas. No locks, semaphores, distributed limiter, new dependency or fire-and-forget execution queue are introduced.

## Polling, retention and batching decisions

- Healthy cycles that processed work can continue immediately; cycles with no progress retain a minimum poll delay. `IdlePollMax = null` preserves fixed idle polling; a configured ceiling enables bounded exponential idle polling with jitter.
- Each worker slot polls independently. With the defaults, `MaxDegreeOfParallelism = null` uses `BatchSize = 100`, and `PollInterval` is one second. For a production starting point, consider explicitly setting `MaxDegreeOfParallelism = 5` and `IdlePollMax = "00:00:05"`, then adjust them using observed queue latency, database capacity and replica count. A longer idle interval can delay detection of new work; after processing work, the idle backoff resets. These are configuration suggestions, not measured optimal values. The defaults remain unchanged because there is no workload measurement supporting a change. `BatchSize` limits admission per manual dispatch call; on a capable worker, it also supplies the slot count when no explicit parallelism is set. It is not a global concurrency limit.
- SQL cleanup can execute up to `CleanupBatchesPerCycle` batches, stopping on a partial/empty batch or cancellation. The default remains one. MongoDB retains its previous periodic cleanup: redundancy was not established for all existing uses, including controlled-clock scenarios. Its native TTL, initialization, index and administrative cleanup are unchanged.
- **Only successfully confirmed `Processed` messages with expired `ExpiresAtUtc` are eligible for automatic removal.** Lease expiry, age, retry exhaustion and terminal failure do not authorize deletion. `ProcessedRetention` remains measured from persisted successful confirmation. Native MongoDB TTL is asynchronous; never rely on immediate physical deletion. There is no supported transition out of `Processed`.
- E12's bulk optimization is intentionally not adopted: no validated cross-provider strategy with individual fencing/reconciliation and fewer round-trips was established. Keep individual conditional writes and bounded concurrency; do not introduce a generic batch that weakens ownership guarantees.

## Compatibility and verification

Release 2.0.0 adds optional public capabilities and configuration, without changing `IOutboxStore` signatures or adding persisted fields/indexes. Existing third-party stores continue to work; complete hardening requires implementing `IOutboxExecutionStore`. Old/new built-in workers can coexist with the same token/version schema and retention policy. Deploy synchronized clocks and configure consistent tolerances before relying on a nonzero skew guard across replicas. Rollback to 1.1.1 requires no data migration, but disables heartbeat, isolated confirmation recovery and sliding dispatch on reverted pods; restore execution timeouts shorter than the lease there.

Regression coverage is implemented in [execution tests](tests/MVFC.Outbox.Tests/Unit/ExecutionHardeningTests.cs), [worker tests](tests/MVFC.Outbox.Tests/Unit/ExecutionWorkerTests.cs), [configuration tests](tests/MVFC.Outbox.Tests/Unit/ExecutionConfigurationTests.cs) and [four-provider contracts](tests/MVFC.Outbox.Tests/Integration/ExecutionLeaseContractTests.cs). Existing storage, EF failure-isolation, schema/TTL, transaction and playground tests remain part of `dotnet cake`. Check the run output and per-file coverage report for the actual validation result; test definitions alone are not execution evidence.

Validation on 2026-11-30: dotnet cake passed 409 tests on .NET 11, including real-provider integration and the Aspire playground. All eight library packages reached 100% line and branch coverage. No coverage filters, thresholds, Cake tasks, TTL initializers or benchmark artifacts were changed.

The major version accounts for observable changes: stricter startup timing validation, the new worker execution model and cancellation error codes. Review existing lease/confirmation budgets before upgrading; old configurations with a very small lease margin may now be rejected. If backoffice automation filters `TaskCanceledException`, accept both historical values and the new `ExecutionTimeout`/`ExecutionStopped` values. Existing persisted error codes are not rewritten. No data/schema migration is needed.

If rolling back the conditional-validation fix, restore a valid `LeaseRenewalInterval` or use `null`, even with renewal disabled: the earlier build still validates that unused interval and its lease margin.
