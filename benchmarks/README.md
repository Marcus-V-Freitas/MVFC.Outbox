# Dispatch benchmarks

[English](README.md) | [Português (Brasil)](README.pt-BR.md)

Two scenarios measure different costs: the **microbenchmark** measures library overhead and allocations; the **load test** uses real databases, a Pub/Sub emulator and workers in separate processes.

## Results

Published measurements predate configuration 5.0.0. They do not measure the new concurrency defaults, lease calculation or persistence recovery; preserve source fingerprints when comparing revisions.

The latest comparison confirmed **36,000 messages across 36 trials**, covering PostgreSQL, MySQL, MongoDB Driver and MongoDB EF Core. Each configuration ran three trials of 1,000 messages with 1, 2 or 4 replicas and four slots per process.

Pooled throughput from three trials with **four replicas**, in confirmed messages per second:

| Provider | Before | After |
|---|---:|---:|
| PostgreSQL | 158.34 | 473.54 |
| MySQL | 72.42 | 159.39 |
| MongoDB Driver | 67.78 | 378.01 |
| MongoDB EF Core | 77.22 | 284.23 |

All improved over the baseline. Scaling remains limited: from two to four replicas, Driver throughput stayed nearly flat and MongoDB EF lost about 9.8%. There were no message retries, lost leases or persisted failure attempts; MongoDB command failure events did occur. This does not mean contention is absent.

- **Current data:** [consolidated JSON](results/providers/atomic-reservations.json) and [detailed comparison, conditions and MongoDB plans](results/providers/atomic-reservations.md). Results measure standard mappings.
- **Baseline:** [four-provider diagnosis](results/providers/README.md) and [initial PostgreSQL load test](results/load/README.md). Both predate the optimizations.
- **Historical microbenchmarks:** [.NET 10](results/before/results/MVFC.Outbox.Benchmarks.DispatchBenchmarks-report-github.md) (`Dry`, one measurement) and [.NET 11](results/net11/results/MVFC.Outbox.Benchmarks.DispatchBenchmarks-report-github.md) (`ShortRun`, three warmups and three measurements). Both predate the 4.0.0 pipeline; files remain unchanged.
- **4.0.0 pipeline microbenchmark:** [.NET 11](results/v4-net11/results/MVFC.Outbox.Benchmarks.DispatchBenchmarks-report-github.md), run on 2026-12-01 with `ShortRun` and `InProcessEmitToolchain`. Batches of 10/100: 75.93/344.69 µs and 46.85/482.74 KB per batch. Only three measurements, with wide confidence intervals.

The microbenchmark uses in-memory persistence and transport. It includes message creation, scopes, delivery and confirmation, without database or network I/O. Different jobs and revisions cannot establish which runtime is faster.

## Reproduce the .NET 11 run

Run from the repository root:

```shell
dotnet run --project benchmarks/MVFC.Outbox.Benchmarks/MVFC.Outbox.Benchmarks.csproj --configuration Release --framework net11.0 -- --filter '*' --job short --inProcess --artifacts benchmarks/results/v4-net11
```

BenchmarkDotNet 0.15.8 does not recognize the .NET 11 SDK in its external validator (`GetRuntimeVersion not implemented for NotRecognized`). `--inProcess` avoids that validator. This command does not change .NET 10 results.

## Load with databases and concurrent replicas

Requirements: .NET 11 SDK, Docker with Linux containers, image registry access and memory for the database, emulator and workers. Run from the repository root:

```powershell
$env:OUTBOX_LOAD_PROVIDER = "mongoef" # postgres (default), mysql, mongo, mongoef
dotnet run --project benchmarks/MVFC.Outbox.LoadBenchmarks/MVFC.Outbox.LoadBenchmarks.csproj --configuration Release -- 1000 3
```

Arguments specify messages per trial and repetitions per replica count. These defaults produce nine trials: three each with 1, 2 and 4 processes sharing one database and topic. Four slots per replica give total concurrency of 4/8/16.

The [scenario](MVFC.Outbox.LoadBenchmarks/Program.cs) uses the library worker and Wolverine/Pub/Sub. Each invocation creates a temporary database and emulator, clears only temporary data and stops processes and containers on exit. Ctrl+C cancels. Limits: two minutes per trial and 15 minutes per invocation.

| Setting | Value |
|---|---|
| Database images | `postgres:18.3`, `mysql:8.0`, `mongo:8.0`; MongoDB uses a single-node replica set. |
| Load | Fixed backlog without new arrivals; a 256-character content field. |
| Worker | Four slots per process, `BatchSize = 100`, 20 ms polling. Each slot reserves one message at a time. |
| Files | `results/load/<UTC timestamp>/`: environment, source hash and trial JSON. |

Providers use the same load and worker settings. Database durability and isolation defaults differ; results compare library paths in this environment, without ranking the databases.

| Metric | Meaning |
|---|---|
| `ConfirmedPerSecond` | Confirmations divided by time from releasing replicas to observing a completed backlog. Includes host startup and up to one extra monitor interval. |
| `CreatedToProcessedMs` | p50/p95/p99 from creation to processing: includes preparation, pre-worker waiting, queueing and delivery. Does not measure subscriber latency. |
| `WorkerMetrics` | Processed messages, lost leases, retries and EF optimistic conflicts per process, including acquisition conflicts. |
| `SamplesWithLockWait` / `PeakWaitingSessions` | PostgreSQL sessions or InnoDB row-lock waits, sampled every ~100 ms plus query time. Short waits may be missed. MongoDB does not supply these fields. |
| `Deadlocks` | Counter delta when supported; statistics may lag. Null means unavailable, not zero. |
| `PersistedFailureAttempts` | Sum of saved failure attempts, not total deliveries. |

With Pub/Sub, confirmation means broker acceptance followed by saving the Outbox result. Subscriber processing and broker duplicates are not checked. Cleanup preserves indexes.

## Diagnostic controls

These variables affect only the executable, without changing library defaults:

| Variable | Default | Use |
|---|---|---|
| `OUTBOX_LOAD_CASE` | `default` | Scenario label in the report. |
| `OUTBOX_LOAD_SLOTS` | `4` | Positive slots per process. Use `1` to compare distributions with equal total concurrency. |
| `OUTBOX_LOAD_TRANSPORT` | `pubsub` | `noop` removes external delivery; processed rows then do not prove publication. |
| `OUTBOX_LOAD_RENEWAL` | `true` | `false` measures fixed leases. This is not a production recommendation. |
| `OUTBOX_LOAD_EXPLAIN` | `false` | Saves MongoDB plans before trials. Run separately from historical comparisons. |

Reports include `HostStartMs` and `Stages` (count, total, mean, p95 and maximum in ms) for acquisition, execution, confirmation and SQL commands. Acquisition includes empty or unsuccessful polls. Concurrent and nested timings overlap; do not add them as wall-clock time. SQL excludes some result materialization; MongoDB and SQL command measurements have different boundaries.

`SaveConcurrencyFailures` and `OptimisticConflicts` can count the same contention event: do not add them. The native Driver generates no EF events; zero EF events do not prove absence of contention. Command failures and message failures are separate counters.

Controls preserve schema, provider, lease validation and confirmation. Compare equivalent instrumentation: it also has a cost.

## Interpretation limits

- **Local environment:** processes share one host, a Docker database and an emulator. This does not measure cloud capacity or reproduce managed Pub/Sub latency, quotas, authentication, durability or delivery behavior.
- **Short, sequential trials:** startup, JIT, caches, logs, monitoring and I/O affect throughput. Baseline and optimized runs were not interleaved; results do not isolate each cause of the gain.
- **Scope:** results apply to the recorded provider and mapping. Do not extrapolate historical PostgreSQL load to other providers or standard mappings to custom models.
- **Next measurement:** isolated staging, managed Pub/Sub, realistic payloads, sustained arrivals and representative networking. Measure subscriber p95/p99, duplicate IDs, CPU/I/O, connection pools and resource limits.

## Coverage and execution

Both projects are non-packable, use `ExcludeFromCodeCoverage` and stay outside the solution and Cake. Coverage filters and Codecov also exclude `benchmarks`.
