using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using FluentAssertions;
using MVFC.Outbox.Aggregates;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Publishing;
using MVFC.Outbox.Tests.Support;
using MVFC.Outbox.Transport;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class OutboxTelemetryTests
{
    private static readonly string[] _activityNames = ["outbox.dispatch", "outbox.process", "outbox.confirm"];
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Should_count_success_only_after_the_store_confirms_ownership(bool saved)
    {
        // Arrange
        ConcurrentDictionary<string, long> measurements = new(StringComparer.Ordinal);
        ConcurrentBag<string> tagNames = [];
        using var listener = Listen(measurements, tagNames);
        ConcurrentBag<string> activities = [];
        using ActivityListener traces = new()
        {
            ShouldListenTo = source => source.Name == OutboxTelemetry.SourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activity => activities.Add(activity.OperationName),
        };
        ActivitySource.AddActivityListener(traces);
        var store = Substitute.For<IOutboxStore>();
        var transport = Substitute.For<IOutboxTransport>();
        var message = TestData.Message();
        message.LeaseToken = Guid.NewGuid();
        var options = TestData.Options();
        store.ClaimAsync(Arg.Any<DateTime>(), Arg.Any<TimeSpan>(), Arg.Any<int>(), false, Arg.Any<CancellationToken>())
            .Returns(new[] { message });
        store.CompleteAsync(Arg.Any<Guid>(), Arg.Any<Guid>(), Arg.Any<DateTime>(), Arg.Any<DateTime>(), Arg.Any<CancellationToken>()).Returns(saved);
        OutboxDispatcher dispatcher = new(store, transport, options, new FixedTimeProvider(),
            new(options, new Random(123)), NullLogger<OutboxDispatcher>.Instance);

        // Act
        await dispatcher.DispatchAsync(cancellationToken: TestContext.Current.CancellationToken);

        // Assert
        measurements.GetValueOrDefault("outbox.processing.attempts").Should().Be(1);
        measurements.GetValueOrDefault("outbox.processed").Should().Be(saved ? 1 : 0);
        measurements.GetValueOrDefault("outbox.lease_lost").Should().Be(saved ? 0 : 1);
        measurements.GetValueOrDefault("outbox.inflight").Should().Be(0);
        tagNames.Should().OnlyContain(name => name == "provider" || name == "destination.kind");
        activities.Should().Contain(_activityNames);
    }

    [Theory]
    [InlineData(OutboxWriteState.Staged, "outbox.staged")]
    [InlineData(OutboxWriteState.Persisted, "outbox.enqueued")]
    public async Task Should_distinguish_staging_from_observed_persistence(OutboxWriteState state, string expectedCounter)
    {
        // Arrange
        ConcurrentDictionary<string, long> measurements = new(StringComparer.Ordinal);
        using var listener = Listen(measurements, []);
        var store = Substitute.For<IOutboxStore>();
        store.StageAsync(Arg.Any<IReadOnlyList<OutboxMessage>>(), Arg.Any<CancellationToken>()).Returns(state);
        AggregateRegistry aggregates = new();
        aggregates.Map<TestOrder, Guid>(order => order.Id, "order");
        OutboxPublisher publisher = new(store, aggregates, TestData.Options(), new FixedTimeProvider());

        // Act
        await publisher.For(TestData.Order()).To(TestData.TopicId).EnqueueAsync(TestContext.Current.CancellationToken);

        // Assert
        measurements.GetValueOrDefault(expectedCounter).Should().Be(1);
        measurements.Values.Sum().Should().Be(1);
    }

    private static MeterListener Listen(ConcurrentDictionary<string, long> values, ConcurrentBag<string> tags)
    {
        MeterListener listener = new();
        listener.InstrumentPublished = (instrument, current) =>
        {
            if (instrument.Meter.Name == OutboxTelemetry.SourceName)
                current.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, attributes, _) =>
        {
            values.AddOrUpdate(instrument.Name, value, (_, previous) => previous + value);
            foreach (var attribute in attributes)
                tags.Add(attribute.Key);
        });
        listener.Start();
        return listener;
    }
}
