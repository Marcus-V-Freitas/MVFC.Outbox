```

BenchmarkDotNet v0.15.8, Windows 11 (10.0.26300.9974)
Unknown processor
.NET SDK 11.0.100
  [Host] : .NET 11.0.0 (11.0.0, 11.0.26.53018), X64 RyuJIT x86-64-v3

Job=ShortRun  Toolchain=InProcessEmitToolchain  IterationCount=3  
LaunchCount=1  WarmupCount=3  

```
| Method   | BatchSize | Mean      | Error     | StdDev   | Gen0    | Gen1    | Allocated |
|--------- |---------- |----------:|----------:|---------:|--------:|--------:|----------:|
| **Dispatch** | **10**        |  **75.93 μs** | **273.18 μs** | **14.97 μs** |  **3.6621** |       **-** |  **46.85 KB** |
| **Dispatch** | **100**       | **344.69 μs** | **287.67 μs** | **15.77 μs** | **39.5508** | **11.7188** | **482.74 KB** |
