using MVFC.Outbox.Configuration;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Transport;
using FluentAssertions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using MVFC.Outbox.Tests.Support;
using NSubstitute;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class OutboxDispatcherTests
{
    private readonly IOutboxStore _store = Substitute.For<IOutboxStore>();
    private readonly IOutboxTransport _transport = Substitute.For<IOutboxTransport>();
    private readonly OutboxOptions _options = TestData.Options();
    private readonly FixedTimeProvider _clock = new();

    private OutboxDispatcher Create() => new(_store, _transport, _options, _clock,
        new(_options, new Random(123)), NullLogger<OutboxDispatcher>.Instance);

    private OutboxMessage ArrangeClaim()
    {
        var message = TestData.Message();
        message.LeaseToken = Guid.NewGuid();
        _store.ClaimAsync(_clock.Now.UtcDateTime, _options.LeaseDuration, _options.BatchSize, false, TestContext.Current.CancellationToken)
            .Returns(new[] { message });
        return message;
    }

    [Fact]
    public async Task Should_complete_only_after_the_transport_confirms()
    {
        // Arrange
        var message = ArrangeClaim();
        TaskCompletionSource confirmation = new(TaskCreationOptions.RunContinuationsAsynchronously);
        _transport.PublishAsync(message, "orders-created", Arg.Is<CancellationToken>(x => !x.IsCancellationRequested))
            .Returns(new ValueTask(confirmation.Task));
        _store.CompleteAsync(message.Id, message.LeaseToken!.Value, _clock.Now.UtcDateTime,
            _clock.Now.UtcDateTime + _options.ProcessedRetention, TestContext.Current.CancellationToken).Returns(true);

        // Act
        var dispatch = Create().DispatchAsync(cancellationToken: TestContext.Current.CancellationToken).AsTask();
        await _store.DidNotReceive().CompleteAsync(Arg.Any<Guid>(), Arg.Any<Guid>(), Arg.Any<DateTime>(), Arg.Any<DateTime>(), Arg.Any<CancellationToken>());
        confirmation.SetResult();
        var result = await dispatch;

        // Assert
        result.Should().Be(new OutboxDispatchResult(1, 1, 0, 0));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Should_persist_a_sanitized_failure_and_a_future_retry(bool exhausted)
    {
        // Arrange
        var message = ArrangeClaim();
        if (exhausted)
            message.Attempts = _options.MaximumAttempts - 1;
        _transport.PublishAsync(message, "orders-created", Arg.Is<CancellationToken>(x => !x.IsCancellationRequested))
            .Returns(_ => ValueTask.FromException(new InvalidOperationException("physical-topic-must-not-be-stored")));
        _store.FailAsync(message.Id, message.LeaseToken!.Value, _clock.Now.UtcDateTime,
            Arg.Is<DateTime>(x => x > _clock.Now.UtcDateTime), nameof(InvalidOperationException), exhausted, TestContext.Current.CancellationToken)
            .Returns(true);

        // Act
        var result = await Create().DispatchAsync(cancellationToken: TestContext.Current.CancellationToken);

        // Assert
        result.Should().Be(new OutboxDispatchResult(1, 0, 1, 0));
        await _store.DidNotReceive().CompleteAsync(Arg.Any<Guid>(), Arg.Any<Guid>(), Arg.Any<DateTime>(), Arg.Any<DateTime>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Should_log_the_failed_message_and_destination_without_losing_the_retry()
    {
        // Arrange
        var message = ArrangeClaim();
        InvalidOperationException exception = new("broker unavailable");
        var logger = Substitute.For<ILogger<OutboxDispatcher>>();
        logger.IsEnabled(LogLevel.Warning).Returns(true);
        _transport.PublishAsync(message, "orders-created", Arg.Is<CancellationToken>(token => !token.IsCancellationRequested))
            .Returns(_ => ValueTask.FromException(exception));
        _store.FailAsync(message.Id, message.LeaseToken!.Value, _clock.Now.UtcDateTime,
            Arg.Is<DateTime>(retry => retry > _clock.Now.UtcDateTime), nameof(InvalidOperationException), false,
            TestContext.Current.CancellationToken).Returns(true);
        OutboxDispatcher dispatcher = new(_store, _transport, _options, _clock,
            new(_options, new Random(123)), logger);

        // Act
        var result = await dispatcher.DispatchAsync(cancellationToken: TestContext.Current.CancellationToken);

        // Assert
        result.Should().Be(new OutboxDispatchResult(1, 0, 1, 0));
        var log = logger.ReceivedCalls().Should().ContainSingle(call => call.GetMethodInfo().Name == nameof(ILogger.Log))
            .Subject.GetArguments();
        log[0].Should().Be(LogLevel.Warning);
        log[1].Should().Be(new EventId(1001, "PublicationFailed"));
        log[3].Should().BeSameAs(exception);
        var properties = ((IEnumerable<KeyValuePair<string, object?>>)log[2]!).ToDictionary(pair => pair.Key, pair => pair.Value);
        properties["MessageId"].Should().Be(message.Id);
        properties["TopicId"].Should().Be(message.TopicId);
        log[2]!.ToString().Should().Contain(message.Id.ToString()).And.Contain(message.TopicId.ToString());
        await _store.DidNotReceive().CompleteAsync(Arg.Any<Guid>(), Arg.Any<Guid>(), Arg.Any<DateTime>(),
            Arg.Any<DateTime>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Should_preserve_messages_whose_topic_mapping_was_removed()
    {
        // Arrange
        var message = ArrangeClaim();
        _options.Topics.Clear();
        _store.FailAsync(message.Id, message.LeaseToken!.Value, _clock.Now.UtcDateTime,
            Arg.Is<DateTime>(x => x > _clock.Now.UtcDateTime), "TopicMappingMissing", true, TestContext.Current.CancellationToken).Returns(true);

        // Act
        var result = await Create().DispatchAsync(cancellationToken: TestContext.Current.CancellationToken);

        // Assert
        result.Failed.Should().Be(1);
        await _transport.DidNotReceive().PublishAsync(Arg.Any<OutboxMessage>(), Arg.Any<string>(), Arg.Any<CancellationToken>());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Should_report_a_lease_lost_during_the_publication(bool failure)
    {
        // Arrange
        var message = ArrangeClaim();
        if (failure)
            _transport.PublishAsync(message, "orders-created", Arg.Is<CancellationToken>(x => !x.IsCancellationRequested))
                .Returns(_ => ValueTask.FromException(new IOException()));

        // Act
        var result = await Create().DispatchAsync(cancellationToken: TestContext.Current.CancellationToken);

        // Assert
        result.LostLeases.Should().Be(1);
        result.Published.Should().Be(0);
    }

    [Fact]
    public async Task Should_reject_an_unreserved_message()
    {
        // Arrange
        ArrangeClaim().LeaseToken = null;

        // Act
        var act = async () => await Create().DispatchAsync(cancellationToken: TestContext.Current.CancellationToken);

        // Assert
        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task Should_dispatch_an_empty_batch()
    {
        // Arrange
        _store.ClaimAsync(_clock.Now.UtcDateTime, _options.LeaseDuration, _options.BatchSize, true, TestContext.Current.CancellationToken)
            .Returns(Array.Empty<OutboxMessage>());

        // Act
        var result = await Create().DispatchAsync(true, TestContext.Current.CancellationToken);

        // Assert
        result.Should().Be(new OutboxDispatchResult(0, 0, 0, 0));
    }

    [Fact]
    public async Task Should_park_a_handler_task_when_using_the_transport_only_constructor()
    {
        // Arrange
        var message = ArrangeClaim();
        message.DestinationKind = OutboxDestinationKind.Handler;
        _options.HandlerRoutes.Add(message.TopicId, message.MessageType);
        _store.FailAsync(message.Id, message.LeaseToken!.Value, _clock.Now.UtcDateTime,
            Arg.Is<DateTime>(x => x > _clock.Now.UtcDateTime), "HandlerMappingMissing", true, TestContext.Current.CancellationToken)
            .Returns(true);

        // Act
        var result = await Create().DispatchAsync(cancellationToken: TestContext.Current.CancellationToken);

        // Assert
        result.Failed.Should().Be(1);
        await _transport.DidNotReceive().PublishAsync(Arg.Any<OutboxMessage>(), Arg.Any<string>(), Arg.Any<CancellationToken>());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Should_preserve_the_lease_on_shutdown_but_schedule_a_retry_on_timeout(bool shutdown)
    {
        // Arrange
        ManualTimeProvider clock = new();
        using var stopping = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var message = TestData.Message();
        message.LeaseToken = Guid.NewGuid();
        _store.ClaimAsync(clock.Now.UtcDateTime, _options.LeaseDuration, _options.BatchSize, false, stopping.Token)
            .Returns(new[] { message });
        _transport.PublishAsync(message, "orders-created", Arg.Is<CancellationToken>(x => x.CanBeCanceled))
            .Returns(call => new ValueTask(Task.Delay(Timeout.InfiniteTimeSpan, call.ArgAt<CancellationToken>(2))));
        _store.FailAsync(message.Id, message.LeaseToken.Value, clock.Now.UtcDateTime,
            Arg.Is<DateTime>(x => x > clock.Now.UtcDateTime), nameof(TaskCanceledException), false, stopping.Token).Returns(true);
        OutboxDispatcher dispatcher = new(_store, _transport, _options, clock,
            new(_options, new Random(123)), NullLogger<OutboxDispatcher>.Instance);

        // Act
        var dispatch = dispatcher.DispatchAsync(cancellationToken: stopping.Token).AsTask();
        var timer = await clock.NextTimerAsync(TestContext.Current.CancellationToken);
        if (shutdown)
            stopping.Cancel();
        else
            timer.Fire();

        // Assert
        if (shutdown)
        {
            var act = async () => await dispatch;
            await act.Should().ThrowAsync<OperationCanceledException>();
            await _store.DidNotReceive().FailAsync(Arg.Any<Guid>(), Arg.Any<Guid>(), Arg.Any<DateTime>(), Arg.Any<DateTime>(),
                Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<CancellationToken>());
        }
        else
            (await dispatch).Should().Be(new OutboxDispatchResult(1, 0, 1, 0));
        await _store.DidNotReceive().CompleteAsync(Arg.Any<Guid>(), Arg.Any<Guid>(), Arg.Any<DateTime>(), Arg.Any<DateTime>(), Arg.Any<CancellationToken>());
    }
}
