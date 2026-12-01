using System.Diagnostics.Metrics;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Extensions;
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
        var persistence = Substitute.For<IOutboxPersistence, IOutboxBacklogReader>();

        var reader = (IOutboxBacklogReader)persistence;

        var clock = new ManualTimeProvider();

        reader.ReadBacklogAsync(
            Arg.Is<DateTime>(now => now == FixedTimeProvider.Initial.UtcDateTime || now == FixedTimeProvider.Initial.UtcDateTime.AddSeconds(5)),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(new OutboxBacklogSnapshot(3, clock.Now.UtcDateTime.AddMinutes(-1)), new OutboxBacklogSnapshot(0, null));

        await using var provider = Provider(persistence, clock);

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
        await reader.Received(1).ReadBacklogAsync(FixedTimeProvider.Initial.UtcDateTime,
            Arg.Is<CancellationToken>(token => token.CanBeCanceled));
        await reader.Received(1).ReadBacklogAsync(FixedTimeProvider.Initial.UtcDateTime.AddSeconds(5),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled));
    }

    [Fact]
    public async Task Should_resume_sampling_after_a_transient_store_failure()
    {
        // Arrange
        var persistence = Substitute.For<IOutboxPersistence, IOutboxBacklogReader>();

        var reader = (IOutboxBacklogReader)persistence;

        var clock = new ManualTimeProvider();

        reader.ReadBacklogAsync(
            Arg.Is<DateTime>(now => now == FixedTimeProvider.Initial.UtcDateTime),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(_ => ValueTask.FromException<OutboxBacklogSnapshot>(new IOException("snapshot unavailable")),
                _ => ValueTask.FromResult(new OutboxBacklogSnapshot(2, clock.Now.UtcDateTime)));

        await using var provider = Provider(persistence, clock);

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
        await reader.Received(2).ReadBacklogAsync(
            Arg.Is<DateTime>(now => now == FixedTimeProvider.Initial.UtcDateTime),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled));
    }

    [Fact]
    public async Task Should_not_emit_an_invented_zero_snapshot_while_the_first_read_is_cancelled()
    {
        // Arrange
        var persistence = Substitute.For<IOutboxPersistence, IOutboxBacklogReader>();

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var reader = (IOutboxBacklogReader)persistence;

        reader.ReadBacklogAsync(
            Arg.Is<DateTime>(now => now == FixedTimeProvider.Initial.UtcDateTime),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(call =>
            {
                entered.TrySetResult();

                return new ValueTask<OutboxBacklogSnapshot>(WaitForCancellationAsync(call.ArgAt<CancellationToken>(1)));
            });

        await using var provider = Provider(persistence, new ManualTimeProvider());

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
        var persistence = Substitute.For<IOutboxPersistence>();

        var clock = new ManualTimeProvider();

        await using var provider = Provider(persistence, clock);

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
        persistence.ReceivedCalls().Should().BeEmpty();
    }

    private static async Task<OutboxBacklogSnapshot> WaitForCancellationAsync(CancellationToken token)
    {
        await Task.Delay(Timeout.InfiniteTimeSpan, token);
        throw new InvalidOperationException("The cancelled read must not produce a snapshot.");
    }

    private static ServiceProvider Provider(IOutboxPersistence persistence, TimeProvider clock)
    {
        var services = new ServiceCollection();

        services.AddDbContext<OutboxDbContext>(db => db.UseInMemoryDatabase(Guid.NewGuid().ToString()));
        services.AddSingleton(clock);
        services.AddOutbox(new ConfigurationBuilder().Build(), builder =>
        {
            builder.Options.Topics = TestData.Options().Topics;
            builder.Options.BacklogSamplingInterval = TimeSpan.FromSeconds(5);
            builder.UsePersistence<EntityFrameworkOutboxPersistence<OutboxDbContext>>();
        });
        services.AddSingleton(persistence);

        return services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
    }

    private static MeterListener Listen(List<long> pending, List<double> ages)
    {
        var listener = new MeterListener();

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
