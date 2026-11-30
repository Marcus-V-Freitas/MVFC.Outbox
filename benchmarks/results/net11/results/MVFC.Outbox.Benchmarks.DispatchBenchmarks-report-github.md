```

BenchmarkDotNet v0.15.8, Windows 11 (10.0.26300.9974)
Intel Core 9 270H 2.70GHz, 1 CPU, 20 logical and 14 physical cores
.NET SDK 11.0.100
  [Host] : .NET 11.0.0 (11.0.0, 11.0.26.53018), X64 RyuJIT x86-64-v3

Job=ShortRun  Toolchain=InProcessEmitToolchain  IterationCount=3  
LaunchCount=1  WarmupCount=3  

```
| Method   | BatchSize | Mean      | Error     | StdDev   | Gen0    | Gen1   | Allocated |
|--------- |---------- |----------:|----------:|---------:|--------:|-------:|----------:|
| **Dispatch** | **10**        |  **14.40 μs** |  **6.124 μs** | **0.336 μs** |  **1.4648** |      **-** |  **18.44 KB** |
| **Dispatch** | **100**       | **129.17 μs** | **46.726 μs** | **2.561 μs** | **14.4043** | **2.6855** | **177.03 KB** |
