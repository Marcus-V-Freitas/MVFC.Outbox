# Dispatch benchmarks

Measures dispatch coordination and managed memory allocations for batches of 10 and 100 messages. Uses an in-memory persistence provider and transport, and includes message creation in the fake persistence provider. Database, broker and network throughput are outside this measurement.

## Results

- [.NET 10 historical results](results/before/results/MVFC.Outbox.Benchmarks.DispatchBenchmarks-report-github.md): preserved unchanged, using `Dry` (one cold-start measurement).

- [.NET 11 results](results/net11/results/MVFC.Outbox.Benchmarks.DispatchBenchmarks-report-github.md): `ShortRun`, three warmups and three measured iterations, using `InProcessEmitToolchain` on .NET 11.0.0.

The saved .NET 10 and .NET 11 results predate the unified pipeline in 4.0.0. They remain historical measurements, not performance evidence for the current implementation. The current benchmark uses the scoped dispatcher and implements the required execution persistence contract; no saved result files were regenerated.

The runs use different benchmark jobs and code revisions, so the results cannot show whether one runtime is faster or slower. The short .NET 11 run also has wide confidence intervals. For a reliable comparison, use equivalent jobs, the same source revision and controlled environments.

## Reproduce the .NET 11 run

```shell
dotnet run --project benchmarks/MVFC.Outbox.Benchmarks/MVFC.Outbox.Benchmarks.csproj --configuration Release --framework net11.0 -- --filter '*' --job short --inProcess --artifacts benchmarks/results/net11
```

Run from the repository root. BenchmarkDotNet 0.15.8 cannot validate the .NET 11 SDK for an external process (`GetRuntimeVersion not implemented for NotRecognized`). The official `--inProcess` toolchain runs on the actual .NET 11 host and skips that validator.

This command does not run or overwrite the historical .NET 10 benchmark.

The benchmark assembly uses `ExcludeFromCodeCoverage`. Its sources are also excluded by the coverage filters and Codecov. Benchmarks run separately from the Cake test pipeline.
