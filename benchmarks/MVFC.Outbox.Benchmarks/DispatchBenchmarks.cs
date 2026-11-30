using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.Logging.Abstractions;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Processing;

namespace MVFC.Outbox.Benchmarks;

/// <summary>Orchestration overhead only; no network, database or broker throughput claims.</summary>
[MemoryDiagnoser]
public class DispatchBenchmarks
{
    private BenchmarkStore store = null!;
    private OutboxDispatcher dispatcher = null!;

    [Params(10, 100)]
    public int BatchSize { get; set; }

    [GlobalSetup]
    public void Setup()
    {
        OutboxOptions options = new() { BatchSize = BatchSize };
        options.Topics[BenchmarkStore.TopicId] = "benchmark";
        store = new();
        dispatcher = new(store, new BenchmarkTransport(), options, TimeProvider.System,
            new(options, Random.Shared), NullLogger<OutboxDispatcher>.Instance);
    }

    [Benchmark]
    public async Task<int> Dispatch()
    {
        store.Reset(BatchSize);
        return (await dispatcher.DispatchAsync().ConfigureAwait(false)).Processed;
    }
}
