using System.Diagnostics.Metrics;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MVFC.Outbox.DependencyInjection;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Tests.Support;
using NSubstitute;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class OutboxBacklogMonitorTests
{
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Should_observe_cached_snapshots_without_querying_the_store_from_gauge_callbacks()
    {
        // Arrange
        var store = Substitute.For<IOutboxStore, IOutboxBacklogReader>();
        var reader = (IOutboxBacklogReader)store;
        ManualTimeProvider clock = new();
        reader.ReadBacklogAsync(Arg.Any<DateTime>(), Arg.Any<CancellationToken>())
            .Returns(new OutboxBacklogSnapshot(3, clock.Now.UtcDateTime.AddMinutes(-1)), new OutboxBacklogSnapshot(0, null));
        await using var provider = Provider(store, clock);
        var monitor = provider.GetServices<IHostedService>().Should().ContainSingle().Subject;
        var pending = new List<long>();
        var ages = new List<double>();
        using var listener = Listen(pending, ages);

        // Act
        await monitor.StartAsync(Token);
        var first = await clock.NextTimerAsync(Token);
        listener.RecordObservableInstruments();
        listener.RecordObservableInstruments();
        var readsBeforeNextSample = reader.ReceivedCalls().Count();
        clock.Now += TimeSpan.FromSeconds(5);
        first.Fire();
        await clock.NextTimerAsync(Token);
        listener.RecordObservableInstruments();
        await monitor.StopAsync(Token);

        // Assert
        pending.Should().Equal(3, 3, 0);
        ages.Should().Equal(60, 60, 0);
        readsBeforeNextSample.Should().Be(1);
        await reader.Received(2).ReadBacklogAsync(Arg.Any<DateTime>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Should_resume_sampling_after_a_transient_store_failure()
    {
        // Arrange
        var store = Substitute.For<IOutboxStore, IOutboxBacklogReader>();
        var reader = (IOutboxBacklogReader)store;
        ManualTimeProvider clock = new();
        reader.ReadBacklogAsync(Arg.Any<DateTime>(), Arg.Any<CancellationToken>())
            .Returns(_ => ValueTask.FromException<OutboxBacklogSnapshot>(new IOException("snapshot unavailable")),
                _ => ValueTask.FromResult(new OutboxBacklogSnapshot(2, clock.Now.UtcDateTime)));
        await using var provider = Provider(store, clock);
        var monitor = provider.GetServices<IHostedService>().Single();
        var pending = new List<long>();
        using var listener = Listen(pending, []);

        // Act
        await monitor.StartAsync(Token);
        (await clock.NextTimerAsync(Token)).Fire();
        await clock.NextTimerAsync(Token);
        listener.RecordObservableInstruments();
        await monitor.StopAsync(Token);

        // Assert
        pending.Should().Equal(2);
        await reader.Received(2).ReadBacklogAsync(Arg.Any<DateTime>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Should_not_emit_an_invented_zero_snapshot_while_the_first_read_is_cancelled()
    {
        // Arrange
        var store = Substitute.For<IOutboxStore, IOutboxBacklogReader>();
        TaskCompletionSource entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var reader = (IOutboxBacklogReader)store;
        reader.ReadBacklogAsync(Arg.Any<DateTime>(), Arg.Any<CancellationToken>()).Returns(call =>
        {
            entered.TrySetResult();
            return new ValueTask<OutboxBacklogSnapshot>(WaitForCancellationAsync(call.ArgAt<CancellationToken>(1)));
        });
        await using var provider = Provider(store, new ManualTimeProvider());
        var monitor = provider.GetServices<IHostedService>().Single();
        var pending = new List<long>();
        var ages = new List<double>();
        using var listener = Listen(pending, ages);

        // Act
        await monitor.StartAsync(Token);
        await entered.Task.WaitAsync(Token);
        listener.RecordObservableInstruments();
        await monitor.StopAsync(Token);

        // Assert
        pending.Should().BeEmpty();
        ages.Should().BeEmpty();
    }

    [Fact]
    public async Task Should_stop_after_an_unsupported_store_without_creating_false_measurements()
    {
        // Arrange
        var store = Substitute.For<IOutboxStore>();
        ManualTimeProvider clock = new();
        await using var provider = Provider(store, clock);
        var monitor = provider.GetServices<IHostedService>().Single();
        var pending = new List<long>();
        using var listener = Listen(pending, []);

        // Act
        await monitor.StartAsync(Token);
        await clock.NextTimerAsync(Token);
        listener.RecordObservableInstruments();
        await monitor.StopAsync(Token);

        // Assert
        pending.Should().BeEmpty();
        store.ReceivedCalls().Should().BeEmpty();
    }

    private static async Task<OutboxBacklogSnapshot> WaitForCancellationAsync(CancellationToken token)
    {
        await Task.Delay(Timeout.InfiniteTimeSpan, token);
        throw new InvalidOperationException("The cancelled read must not produce a snapshot.");
    }

    private static ServiceProvider Provider(IOutboxStore store, TimeProvider clock)
    {
        ServiceCollection services = new();
        services.AddDbContext<OutboxDbContext>(db => db.UseInMemoryDatabase(Guid.NewGuid().ToString()));
        services.AddSingleton(clock);
        services.AddOutbox(new ConfigurationBuilder().Build(), builder =>
        {
            builder.Options.Topics = TestData.Options().Topics;
            builder.Options.BacklogSamplingInterval = TimeSpan.FromSeconds(5);
            builder.UseStore<EntityFrameworkOutboxStore<OutboxDbContext>>();
        });
        services.AddSingleton(store);
        return services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
    }

    private static MeterListener Listen(List<long> pending, List<double> ages)
    {
        MeterListener listener = new();
        listener.InstrumentPublished = (instrument, current) =>
        {
            if (instrument.Meter.Name == OutboxTelemetry.SourceName &&
                (instrument.Name == "outbox.pending" || instrument.Name == "outbox.oldest_pending.age"))
                current.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((_, value, _, _) => pending.Add(value));
        listener.SetMeasurementEventCallback<double>((_, value, _, _) => ages.Add(value));
        listener.Start();
        return listener;
    }
}
