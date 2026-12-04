using FluentAssertions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Tests.Support;
using MVFC.Outbox.Transport;
using NSubstitute;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class OutboxDispatcherTests : IDisposable
{
    private readonly IOutboxExecutionPersistence _persistence = Substitute.For<IOutboxExecutionPersistence>();

    private readonly IOutboxTransport _transport = Substitute.For<IOutboxTransport>();

    private readonly OutboxOptions _options = TestData.Options();

    private readonly FixedTimeProvider _clock = new FixedTimeProvider();

    private readonly DispatcherFactory _dispatchers = new DispatcherFactory();

    public OutboxDispatcherTests()
    {
        _options.EnableLeaseRenewal = false;
        _options.ConfirmationRetryAttempts = 1;
    }

    public void Dispose() => _dispatchers.Dispose();

    private OutboxDispatcher Create() => _dispatchers.Create(_persistence, _transport, _options, _clock);

    private OutboxMessage ArrangeClaim()
    {
        var message = TestData.Message();

        message.LeaseToken = Guid.NewGuid();
        message.LeaseUntilUtc = _clock.Now.UtcDateTime + _options.LeaseDuration;
        _persistence.ReadExecutionAsync(message.Id, Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(message);
        _persistence.ClaimAsync(_clock.Now.UtcDateTime, _options.LeaseDuration, Math.Min(_options.BatchSize, _options.MaxDegreeOfParallelism ?? 5), false, TestContext.Current.CancellationToken)
            .Returns(new[] { message });

        return message;
    }

    [Fact]
    public async Task Should_complete_only_after_the_transport_confirms()
    {
        // Arrange
        var message = ArrangeClaim();

        var confirmation = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        _transport.PublishAsync(message, "orders-created", Arg.Is<CancellationToken>(x => !x.IsCancellationRequested))
            .Returns(new ValueTask(confirmation.Task));
        _persistence.CompleteAsync(
            message.Id,
            message.LeaseToken!.Value,
            _clock.Now.UtcDateTime,
            _clock.Now.UtcDateTime + _options.ProcessedRetention,
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(true);

        // Act
        var dispatch = Create().DispatchAsync(cancellationToken: TestContext.Current.CancellationToken).AsTask();

        await _persistence.DidNotReceive().CompleteAsync(
            Arg.Any<Guid>(),
            Arg.Any<Guid>(),
            Arg.Any<DateTime>(),
            Arg.Any<DateTime>(),
            Arg.Any<CancellationToken>());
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
            message.RetryCount = _options.MaximumAttempts - 1;

        _transport.PublishAsync(message, "orders-created", Arg.Is<CancellationToken>(x => !x.IsCancellationRequested))
            .Returns(_ => ValueTask.FromException(new InvalidOperationException("physical-topic-must-not-be-stored")));
        _persistence.FailAsync(
            message.Id,
            message.LeaseToken!.Value,
            _clock.Now.UtcDateTime,
            Arg.Is<DateTime>(x => x > _clock.Now.UtcDateTime),
            nameof(InvalidOperationException),
            exhausted,
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(true);

        // Act
        var result = await Create().DispatchAsync(cancellationToken: TestContext.Current.CancellationToken);

        // Assert
        result.Should().Be(new OutboxDispatchResult(1, 0, 1, 0));
        await _persistence.DidNotReceive().CompleteAsync(
            Arg.Any<Guid>(),
            Arg.Any<Guid>(),
            Arg.Any<DateTime>(),
            Arg.Any<DateTime>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Should_retry_only_confirmation_when_constructed_directly_with_renewal_disabled()
    {
        // Arrange
        var message = ArrangeClaim();

        _options.ConfirmationRetryAttempts = 2;
        _options.InitialRetryDelay = TimeSpan.FromMilliseconds(1);
        _persistence.CompleteAsync(
            message.Id,
            message.LeaseToken!.Value,
            _clock.Now.UtcDateTime,
            _clock.Now.UtcDateTime + _options.ProcessedRetention,
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(_ => ValueTask.FromException<bool>(new IOException("response unavailable")),
                _ => ValueTask.FromResult(true));

        // Act
        var result = await Create().DispatchAsync(cancellationToken: TestContext.Current.CancellationToken);

        // Assert
        result.Should().Be(new OutboxDispatchResult(1, 1, 0, 0));
        await _transport.Received(1).PublishAsync(message, "orders-created",
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested));
        await _persistence.Received(2).ReadExecutionAsync(message.Id,
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested));
        await _persistence.Received(2).CompleteAsync(message.Id, message.LeaseToken.Value,
            _clock.Now.UtcDateTime, _clock.Now.UtcDateTime + _options.ProcessedRetention,
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested));
        await _persistence.DidNotReceive().RenewAsync(Arg.Any<Guid>(), Arg.Any<Guid>(), Arg.Any<DateTime>(),
            Arg.Any<TimeSpan>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Should_log_the_failed_message_and_destination_without_losing_the_retry()
    {
        // Arrange
        var message = ArrangeClaim();

        var exception = new InvalidOperationException("broker unavailable");

        var logger = Substitute.For<ILogger<OutboxDispatcher>>();

        logger.IsEnabled(LogLevel.Warning).Returns(true);
        _transport.PublishAsync(message, "orders-created", Arg.Is<CancellationToken>(token => !token.IsCancellationRequested))
            .Returns(_ => ValueTask.FromException(exception));
        _persistence.FailAsync(message.Id, message.LeaseToken!.Value, _clock.Now.UtcDateTime,
            Arg.Is<DateTime>(retry => retry > _clock.Now.UtcDateTime), nameof(InvalidOperationException), false,
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested)).Returns(true);

        var dispatcher = _dispatchers.Create(_persistence, _transport, _options, _clock, logger);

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
        properties["TopicId"].Should().Be(message.EventType);
        log[2]!.ToString().Should().Contain(message.Id.ToString()).And.Contain(message.EventType.ToString());
        await _persistence.DidNotReceive().CompleteAsync(Arg.Any<Guid>(), Arg.Any<Guid>(), Arg.Any<DateTime>(),
            Arg.Any<DateTime>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Should_preserve_messages_whose_topic_mapping_was_removed()
    {
        // Arrange
        var message = ArrangeClaim();

        _options.Topics.Clear();
        _persistence.FailAsync(
            message.Id,
            message.LeaseToken!.Value,
            _clock.Now.UtcDateTime,
            Arg.Is<DateTime>(x => x > _clock.Now.UtcDateTime),
            "TopicMappingMissing",
            true,
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(true);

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
    public async Task Should_report_an_unreserved_message_without_confirming_it()
    {
        // Arrange
        ArrangeClaim().LeaseToken = null;

        // Act
        var result = await Create().DispatchAsync(cancellationToken: TestContext.Current.CancellationToken);

        // Assert
        result.LostLeases.Should().Be(1);
        await _persistence.DidNotReceive().CompleteAsync(Arg.Any<Guid>(), Arg.Any<Guid>(), Arg.Any<DateTime>(),
            Arg.Any<DateTime>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Should_dispatch_an_empty_batch()
    {
        // Arrange
        _persistence.ClaimAsync(_clock.Now.UtcDateTime, _options.LeaseDuration, Math.Min(_options.BatchSize, _options.MaxDegreeOfParallelism ?? 5), true, TestContext.Current.CancellationToken)
            .Returns(Array.Empty<OutboxMessage>());

        // Act
        var result = await Create().DispatchAsync(true, TestContext.Current.CancellationToken);

        // Assert
        result.Should().Be(new OutboxDispatchResult(0, 0, 0, 0));
    }

    [Fact]
    public async Task Should_park_a_handler_task_when_no_handler_registry_is_registered()
    {
        // Arrange
        var message = ArrangeClaim();

        message.DestinationKind = OutboxDestinationKind.Handler;
        _options.HandlerRoutes.Add(message.EventType, message.MessageType);
        _persistence.FailAsync(
            message.Id,
            message.LeaseToken!.Value,
            _clock.Now.UtcDateTime,
            Arg.Is<DateTime>(x => x > _clock.Now.UtcDateTime),
            "HandlerMappingMissing",
            true,
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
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
        var clock = new ManualTimeProvider();

        using var stopping = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);

        var message = TestData.Message();

        message.LeaseToken = Guid.NewGuid();
        message.LeaseUntilUtc = clock.Now.UtcDateTime + _options.LeaseDuration;
        _persistence.ReadExecutionAsync(message.Id, Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(message);
        _persistence.ClaimAsync(clock.Now.UtcDateTime, _options.LeaseDuration, Math.Min(_options.BatchSize, _options.MaxDegreeOfParallelism ?? 5), false, stopping.Token)
            .Returns(new[] { message });
        _transport.PublishAsync(message, "orders-created", Arg.Is<CancellationToken>(x => x.CanBeCanceled))
            .Returns(call => new ValueTask(Task.Delay(Timeout.InfiniteTimeSpan, call.ArgAt<CancellationToken>(2))));
        _persistence.FailAsync(
            message.Id,
            message.LeaseToken.Value,
            clock.Now.UtcDateTime,
            Arg.Is<DateTime>(x => x > clock.Now.UtcDateTime),
            "ExecutionTimeout",
            false,
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(true);

        var dispatcher = _dispatchers.Create(_persistence, _transport, _options, clock, NullLogger<OutboxDispatcher>.Instance);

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
            await _persistence.DidNotReceive().FailAsync(Arg.Any<Guid>(), Arg.Any<Guid>(), Arg.Any<DateTime>(), Arg.Any<DateTime>(),
                Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<CancellationToken>());
        }
        else
            (await dispatch).Should().Be(new OutboxDispatchResult(1, 0, 1, 0));

        await _persistence.DidNotReceive().CompleteAsync(
            Arg.Any<Guid>(),
            Arg.Any<Guid>(),
            Arg.Any<DateTime>(),
            Arg.Any<DateTime>(),
            Arg.Any<CancellationToken>());
    }
}
