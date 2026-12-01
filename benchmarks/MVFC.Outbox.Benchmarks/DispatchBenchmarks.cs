using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Transport;

namespace MVFC.Outbox.Benchmarks;

/// <summary>Orchestration overhead only; no network, database or broker throughput claims.</summary>
[MemoryDiagnoser]
public class DispatchBenchmarks
{
    private BenchmarkPersistence persistence = null!;

    private OutboxDispatcher dispatcher = null!;

    private ServiceProvider _provider = null!;

    [Params(10, 100)]
    public int BatchSize { get; set; }

    [GlobalSetup]
    public void Setup()
    {
        var options = new OutboxOptions() { BatchSize = BatchSize };

        options.Topics[BenchmarkPersistence.TopicId] = "benchmark";
        persistence = new BenchmarkPersistence();

        var services = new ServiceCollection();

        services.AddSingleton<IOutboxPersistence>(persistence);
        services.AddSingleton<IOutboxTransport>(new BenchmarkTransport());
        _provider = services.BuildServiceProvider();

        dispatcher = new OutboxDispatcher(persistence, _provider.GetRequiredService<IServiceScopeFactory>(), options, TimeProvider.System,
            new RetryDelay(options, Random.Shared), NullLogger<OutboxDispatcher>.Instance);
    }

    [GlobalCleanup]
    public void Cleanup() => _provider.Dispose();

    [Benchmark]
    public async Task<int> Dispatch()
    {
        persistence.Reset(BatchSize);

        return (await dispatcher.DispatchAsync().ConfigureAwait(false)).Processed;
    }
}
