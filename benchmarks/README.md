# Dispatch benchmarks

Measures orchestration and managed allocations using an in-memory store and transport, with batches of 10 and 100 messages. Includes message creation in the fake store; it does not measure database, broker or network throughput.

## Results

- [.NET 10 historical results](results/before/results/MVFC.Outbox.Benchmarks.DispatchBenchmarks-report-github.md): preserved unchanged, using `Dry` (one cold-start measurement).
- [.NET 11 results](results/net11/results/MVFC.Outbox.Benchmarks.DispatchBenchmarks-report-github.md): `ShortRun`, three warmups and three measured iterations, using `InProcessEmitToolchain` on .NET 11.0.0.

The jobs and code revisions differ; these results do not establish a runtime performance improvement or regression. The .NET 11 short run also has wide confidence intervals. Use equivalent jobs, source revisions and controlled environments for comparisons.

## Reproduce the .NET 11 run

```shell
dotnet run --project benchmarks/MVFC.Outbox.Benchmarks/MVFC.Outbox.Benchmarks.csproj --configuration Release --framework net11.0 -- --filter '*' --job short --inProcess --artifacts benchmarks/results/net11
```

Run from the repository root. BenchmarkDotNet 0.15.8 does not recognize .NET 11 in its external-process SDK validator (`GetRuntimeVersion not implemented for NotRecognized`); the official `--inProcess` toolchain runs on the actual .NET 11 host without that validator. This command does not execute or overwrite the historical .NET 10 run.

The benchmark assembly carries `ExcludeFromCodeCoverage`; coverage filters and Codecov also exclude benchmark sources. Benchmark execution is separate from the Cake test pipeline.
