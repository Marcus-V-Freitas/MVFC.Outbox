using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using FluentAssertions;
using MVFC.Outbox.Aggregates;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Publishing;
using MVFC.Outbox.Tests.Support;
using MVFC.Outbox.Transport;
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
        var measurements = new ConcurrentDictionary<string, long>(StringComparer.Ordinal);

        ConcurrentBag<string> tagNames = [];

        using var listener = Listen(measurements, tagNames);

        ConcurrentBag<string> activities = [];

        using var traces = new ActivityListener()
        {
            ShouldListenTo = source => source.Name == OutboxTelemetry.SourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activity => activities.Add(activity.OperationName),
        };

        ActivitySource.AddActivityListener(traces);

        var persistence = Substitute.For<IOutboxExecutionPersistence>();

        var transport = Substitute.For<IOutboxTransport>();

        var message = TestData.Message();

        message.LeaseToken = Guid.NewGuid();

        var options = TestData.Options();

        options.EnableLeaseRenewal = false;
        options.ConfirmationRetryAttempts = 1;
        persistence.ClaimAsync(
            Arg.Is<DateTime>(now => now == FixedTimeProvider.Initial.UtcDateTime),
            Arg.Is<TimeSpan>(duration => duration == options.LeaseDuration),
            Arg.Is<int>(count => count == Math.Min(options.BatchSize, options.MaxDegreeOfParallelism ?? 5)),
            false,
            Arg.Is<CancellationToken>(token => token == TestContext.Current.CancellationToken))
            .Returns([message]);
        persistence.CompleteAsync(
            Arg.Is<Guid>(id => id == message.Id),
            Arg.Is<Guid>(leaseToken => leaseToken == message.LeaseToken!.Value),
            Arg.Is<DateTime>(now => now == FixedTimeProvider.Initial.UtcDateTime),
            Arg.Is<DateTime>(expires => expires == FixedTimeProvider.Initial.UtcDateTime + options.ProcessedRetention),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(saved);
        message.LeaseUntilUtc = FixedTimeProvider.Initial.UtcDateTime + options.LeaseDuration;
        persistence.ReadExecutionAsync(message.Id, Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(saved ? message : null);

        using var factory = new DispatcherFactory();

        var dispatcher = factory.Create(persistence, transport, options, new FixedTimeProvider());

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
        var measurements = new ConcurrentDictionary<string, long>(StringComparer.Ordinal);

        using var listener = Listen(measurements, []);

        var persistence = Substitute.For<IOutboxExecutionPersistence>();

        var order = TestData.Order();

        persistence.StageAsync(Arg.Is<IReadOnlyList<OutboxMessage>>(messages => messages.Count == 1 &&
            messages[0].AggregateId == order.Id.ToString() && messages[0].AggregateType == "order" &&
            messages[0].EventType == TestData.TopicId), TestContext.Current.CancellationToken).Returns(state);

        var aggregates = new AggregateRegistry();

        aggregates.Map<TestOrder, Guid>(order => order.Id, "order");

        var publisher = new OutboxPublisher(persistence, aggregates, TestData.Options(), new FixedTimeProvider());

        // Act
        await publisher.For(order).To(TestData.TopicId).EnqueueAsync(TestContext.Current.CancellationToken);

        // Assert
        measurements.GetValueOrDefault(expectedCounter).Should().Be(1);
        measurements.Values.Sum().Should().Be(1);
        await persistence.Received(1).StageAsync(
            Arg.Is<IReadOnlyList<OutboxMessage>>(messages => messages.Count == 1 &&
                messages[0].AggregateId == order.Id.ToString() && messages[0].AggregateType == "order" &&
                messages[0].EventType == TestData.TopicId),
            TestContext.Current.CancellationToken);
    }

    private static MeterListener Listen(ConcurrentDictionary<string, long> values, ConcurrentBag<string> tags)
    {
        var listener = new MeterListener();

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
