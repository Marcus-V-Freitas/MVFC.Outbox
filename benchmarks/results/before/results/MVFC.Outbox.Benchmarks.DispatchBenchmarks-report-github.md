```

BenchmarkDotNet v0.15.8, Windows 11 (10.0.26300.9974)
Intel Core 9 270H 2.70GHz, 1 CPU, 20 logical and 14 physical cores
.NET SDK 11.0.100
  [Host] : .NET 10.0.15 (10.0.15, 10.0.1526.53008), X64 RyuJIT x86-64-v3
  Dry    : .NET 10.0.15 (10.0.15, 10.0.1526.53008), X64 RyuJIT x86-64-v3

Job=Dry  IterationCount=1  LaunchCount=1  
RunStrategy=ColdStart  UnrollFactor=1  WarmupCount=1  

```
| Method   | BatchSize | Mean     | Error | Allocated |
|--------- |---------- |---------:|------:|----------:|
| **Dispatch** | **10**        | **11.32 ms** |    **NA** |  **10.05 KB** |
| **Dispatch** | **100**       | **11.96 ms** |    **NA** |  **92.09 KB** |
