using System.Threading.Channels;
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

public sealed class OutboxReliabilityTests : IDisposable
{
    private readonly IOutboxExecutionPersistence _persistence = Substitute.For<IOutboxExecutionPersistence>();

    private readonly IOutboxTransport _transport = Substitute.For<IOutboxTransport>();

    private readonly OutboxOptions _options = TestData.Options();

    private readonly FixedTimeProvider _clock = new FixedTimeProvider();

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private readonly DispatcherFactory _dispatchers = new DispatcherFactory();

    public OutboxReliabilityTests()
    {
        _options.EnableLeaseRenewal = false;
        _options.ConfirmationRetryAttempts = 1;
    }

    public void Dispose() => _dispatchers.Dispose();

    private OutboxDispatcher Create() => _dispatchers.Create(_persistence, _transport, _options, _clock);

    private void ArrangeMessages(params OutboxMessage[] messages)
    {
        var pending = new Queue<OutboxMessage>(messages);

        foreach (var message in messages)
        {
            message.LeaseToken = Guid.NewGuid();
            message.LeaseUntilUtc = _clock.Now.UtcDateTime + _options.LeaseDuration;
            _persistence.ReadExecutionAsync(message.Id, Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
                .Returns(message);

            _persistence.CompleteAsync(message.Id, message.LeaseToken.Value, _clock.Now.UtcDateTime,
                _clock.Now.UtcDateTime + _options.ProcessedRetention,
                Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested)).Returns(true);
        }

        _persistence.ClaimAsync(
            Arg.Is<DateTime>(now => now == _clock.Now.UtcDateTime),
            Arg.Is<TimeSpan>(duration => duration == _options.LeaseDuration),
            Arg.Is<int>(count => count > 0 && count <= (_options.MaxDegreeOfParallelism ?? _options.BatchSize)),
            false,
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(call => ValueTask.FromResult<IReadOnlyList<OutboxMessage>>(
                Enumerable.Range(0, Math.Min(call.ArgAt<int>(2), pending.Count)).Select(_ => pending.Dequeue()).ToArray()));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Should_drain_started_operations_before_propagating_shutdown(bool cancelledDuringConfirmation)
    {
        // Arrange
        var slow = TestData.Message();

        var fast = TestData.Message();

        ArrangeMessages(slow, fast);

        using var stopping = CancellationTokenSource.CreateLinkedTokenSource(Token);

        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        _transport.PublishAsync(
            slow,
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(new ValueTask(release.Task));
        _transport.PublishAsync(
            fast,
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(_ =>
            {
                if (!cancelledDuringConfirmation)
                    stopping.Cancel();

                return ValueTask.CompletedTask;
            });
        _persistence.CompleteAsync(
            fast.Id,
            Arg.Is<Guid>(leaseToken => leaseToken == fast.LeaseToken!.Value),
            Arg.Is<DateTime>(now => now == _clock.Now.UtcDateTime),
            Arg.Is<DateTime>(expires => expires == _clock.Now.UtcDateTime + _options.ProcessedRetention),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(_ =>
            {
                stopping.Cancel();

                return ValueTask.FromException<bool>(new OperationCanceledException(stopping.Token));
            });

        // Act
        var dispatch = Create().DispatchAsync(cancellationToken: stopping.Token).AsTask();

        var wasWaitingForStartedWork = !dispatch.IsCompleted;

        var hostWasCancelled = stopping.IsCancellationRequested;

        release.SetException(new IOException("late transport failure"));

        var act = async () => await dispatch;

        // Assert
        await act.Should().ThrowAsync<OperationCanceledException>();
        hostWasCancelled.Should().BeTrue();
        wasWaitingForStartedWork.Should().BeTrue();
        await _transport.Received(1).PublishAsync(slow, "orders-created", Arg.Is<CancellationToken>(token => token.CanBeCanceled));
        await _transport.Received(1).PublishAsync(fast, "orders-created", Arg.Is<CancellationToken>(token => token.CanBeCanceled));
        await _persistence.DidNotReceive().FailAsync(Arg.Any<Guid>(), Arg.Any<Guid>(), Arg.Any<DateTime>(),
            Arg.Any<DateTime>(), Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<CancellationToken>());
        await _persistence.Received(1).ClaimAsync(
            Arg.Is<DateTime>(now => now == _clock.Now.UtcDateTime),
            Arg.Is<TimeSpan>(duration => duration == _options.LeaseDuration),
            Arg.Is<int>(count => count > 0 && count <= (_options.MaxDegreeOfParallelism ?? _options.BatchSize)),
            false,
            Arg.Is<CancellationToken>(token => token == stopping.Token));
    }

    [Fact]
    public async Task Should_not_start_a_transport_operation_when_shutdown_occurs_during_reservation()
    {
        // Arrange
        var message = TestData.Message();

        message.LeaseToken = Guid.NewGuid();

        using var stopping = CancellationTokenSource.CreateLinkedTokenSource(Token);

        _persistence.ClaimAsync(
            Arg.Is<DateTime>(now => now == _clock.Now.UtcDateTime),
            Arg.Is<TimeSpan>(duration => duration == _options.LeaseDuration),
            Arg.Is<int>(count => count > 0 && count <= (_options.MaxDegreeOfParallelism ?? _options.BatchSize)),
            false,
            Arg.Is<CancellationToken>(token => token == stopping.Token))
            .Returns(_ =>
            {
                stopping.Cancel();

                return ValueTask.FromResult<IReadOnlyList<OutboxMessage>>([message]);
            });

        // Act
        var act = async () => await Create().DispatchAsync(cancellationToken: stopping.Token);

        // Assert
        await act.Should().ThrowAsync<OperationCanceledException>();
        await _transport.DidNotReceive().PublishAsync(Arg.Any<OutboxMessage>(), Arg.Any<string>(), Arg.Any<CancellationToken>());
        await _persistence.DidNotReceive().CompleteAsync(
            Arg.Any<Guid>(),
            Arg.Any<Guid>(),
            Arg.Any<DateTime>(),
            Arg.Any<DateTime>(),
            Arg.Any<CancellationToken>());
    }

    [Theory]
    [InlineData(1)]
    [InlineData(10)]
    public async Task Should_process_a_full_batch_without_exceeding_the_independent_limit(int parallelism)
    {
        // Arrange
        _options.BatchSize = 100;
        _options.MaxDegreeOfParallelism = parallelism;

        var messages = Enumerable.Range(0, 100).Select(_ => TestData.Message()).ToArray();

        ArrangeMessages(messages);

        var starts = Channel.CreateUnbounded<TaskCompletionSource>();

        var active = 0;

        var maximum = 0;

        async Task ExecuteAsync()
        {
            var current = Interlocked.Increment(ref active);

            Interlocked.Exchange(ref maximum, Math.Max(maximum, current));

            var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            starts.Writer.TryWrite(finish);
            await finish.Task;
            Interlocked.Decrement(ref active);
        }

        _transport.PublishAsync(
            Arg.Is<OutboxMessage>(published => messages.Any(expected => expected.Id == published.Id)),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(_ => new ValueTask(ExecuteAsync()));

        // Act
        var dispatch = Create().DispatchAsync(cancellationToken: Token).AsTask();

        for (var i = 0; i < 100; i++)
            (await starts.Reader.ReadAsync(Token)).SetResult();

        var result = await dispatch;

        // Assert
        maximum.Should().Be(parallelism);
        active.Should().Be(0);
        result.Should().Be(new OutboxDispatchResult(100, 100, 0, 0));
        await _persistence.DidNotReceive().ClaimAsync(Arg.Any<DateTime>(), Arg.Any<TimeSpan>(),
            Arg.Is<int>(count => count > parallelism), Arg.Any<bool>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Should_confirm_a_fast_message_while_another_message_is_still_blocked()
    {
        // Arrange
        var fast = TestData.Message();

        var slow = TestData.Message();

        ArrangeMessages(fast, slow);

        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var confirmed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        _transport.PublishAsync(
            slow,
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(new ValueTask(release.Task));
        _persistence.CompleteAsync(
            fast.Id,
            Arg.Is<Guid>(leaseToken => leaseToken == fast.LeaseToken!.Value),
            Arg.Is<DateTime>(now => now == _clock.Now.UtcDateTime),
            Arg.Is<DateTime>(expires => expires == _clock.Now.UtcDateTime + _options.ProcessedRetention),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(_ =>
            {
                confirmed.SetResult();

                return true;
            });

        // Act
        var dispatch = Create().DispatchAsync(cancellationToken: Token).AsTask();

        await confirmed.Task.WaitAsync(Token);

        var completedBeforeRelease = dispatch.IsCompleted;

        release.SetResult();

        var result = await dispatch;

        // Assert
        completedBeforeRelease.Should().BeFalse();
        result.Processed.Should().Be(2);
    }

    [Fact]
    public async Task Should_not_publish_again_when_confirmation_fails_and_should_confirm_other_results()
    {
        // Arrange
        var first = TestData.Message();

        var second = TestData.Message();

        ArrangeMessages(first, second);
        _persistence.CompleteAsync(
            first.Id,
            Arg.Is<Guid>(leaseToken => leaseToken == first.LeaseToken!.Value),
            Arg.Is<DateTime>(now => now == _clock.Now.UtcDateTime),
            Arg.Is<DateTime>(expires => expires == _clock.Now.UtcDateTime + _options.ProcessedRetention),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(_ => ValueTask.FromException<bool>(new IOException("confirmation unavailable")));

        // Act
        var result = await Create().DispatchAsync(cancellationToken: Token);

        // Assert
        result.Should().Be(new OutboxDispatchResult(2, 1, 0, 1));
        await _transport.Received(1).PublishAsync(
            first,
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled));
        await _transport.Received(1).PublishAsync(
            second,
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled));
        await _persistence.Received(1).CompleteAsync(
            second.Id,
            Arg.Is<Guid>(leaseToken => leaseToken == second.LeaseToken!.Value),
            Arg.Is<DateTime>(now => now == _clock.Now.UtcDateTime),
            Arg.Is<DateTime>(expires => expires == _clock.Now.UtcDateTime + _options.ProcessedRetention),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled));
    }

    [Fact]
    public async Task Should_await_actual_termination_when_an_operation_ignores_cancellation()
    {
        // Arrange
        _options.MaxDegreeOfParallelism = 1;

        var time = new ManualTimeProvider();

        var message = TestData.Message();

        ArrangeMessages(message);

        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        _transport.PublishAsync(
            message,
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(new ValueTask(release.Task));
        _persistence.FailAsync(
            message.Id,
            Arg.Is<Guid>(leaseToken => leaseToken == message.LeaseToken!.Value),
            Arg.Is<DateTime>(now => now == _clock.Now.UtcDateTime),
            Arg.Is<DateTime>(retry => retry > _clock.Now.UtcDateTime),
            nameof(TaskCanceledException),
            false,
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(true);

        var dispatcher = _dispatchers.Create(_persistence, _transport, _options, time, NullLogger<OutboxDispatcher>.Instance);

        // Act
        var dispatch = dispatcher.DispatchAsync(cancellationToken: Token).AsTask();

        (await time.NextTimerAsync(Token)).Fire();

        var endedBeforeOperation = dispatch.IsCompleted;

        release.SetResult();

        var result = await dispatch;

        // Assert
        result.Processed.Should().Be(1);
        endedBeforeOperation.Should().BeFalse();
        await _transport.Received(1).PublishAsync(
            message,
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled));
        await _persistence.Received(1).CompleteAsync(
            message.Id,
            message.LeaseToken!.Value,
            Arg.Is<DateTime>(now => now == _clock.Now.UtcDateTime),
            Arg.Is<DateTime>(expires => expires == _clock.Now.UtcDateTime + _options.ProcessedRetention),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void Should_reject_nonpositive_parallelism(int value)
    {
        // Arrange
        _options.MaxDegreeOfParallelism = value;

        // Act
        var act = _options.Validate;

        // Assert
        act.Should().Throw<InvalidOperationException>();
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void Should_reject_nonpositive_backlog_sampling_intervals(int seconds)
    {
        // Arrange
        _options.BacklogSamplingInterval = TimeSpan.FromSeconds(seconds);

        // Act
        var act = _options.Validate;

        // Assert
        act.Should().Throw<InvalidOperationException>().WithMessage("*BacklogSamplingInterval*");
    }

    [Fact]
    public async Task Should_not_execute_work_when_the_confirmation_margin_has_consumed_the_lease()
    {
        // Arrange
        var message = TestData.Message();

        ArrangeMessages(message);
        message.LeaseUntilUtc = _clock.Now.UtcDateTime + _options.ConfirmationTimeout;

        // Act
        var result = await Create().DispatchAsync(cancellationToken: Token);

        // Assert
        result.LostLeases.Should().Be(1);
        await _transport.DidNotReceive().PublishAsync(Arg.Any<OutboxMessage>(), Arg.Any<string>(), Arg.Any<CancellationToken>());
        await _persistence.Received(1).FailAsync(
            message.Id,
            message.LeaseToken!.Value,
            Arg.Is<DateTime>(now => now == _clock.Now.UtcDateTime),
            Arg.Is<DateTime>(retry => retry > _clock.Now.UtcDateTime),
            "LeaseBudgetExhausted",
            false,
            Arg.Is<CancellationToken>(token => token.CanBeCanceled));
    }

    [Fact]
    public async Task Should_shorten_the_execution_deadline_to_fit_the_remaining_lease()
    {
        // Arrange
        var time = new ManualTimeProvider();

        var message = TestData.Message();

        ArrangeMessages(message);
        message.LeaseUntilUtc = time.Now.UtcDateTime + _options.ConfirmationTimeout + TimeSpan.FromSeconds(3);
        _transport.PublishAsync(
            message,
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(call => new ValueTask(Task.Delay(Timeout.InfiniteTimeSpan, call.ArgAt<CancellationToken>(2))));
        _persistence.FailAsync(
            message.Id,
            Arg.Is<Guid>(leaseToken => leaseToken == message.LeaseToken!.Value),
            Arg.Is<DateTime>(now => now == _clock.Now.UtcDateTime),
            Arg.Is<DateTime>(retry => retry > _clock.Now.UtcDateTime),
            "ExecutionTimeout",
            false,
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(true);

        var dispatcher = _dispatchers.Create(_persistence, _transport, _options, time, NullLogger<OutboxDispatcher>.Instance);

        // Act
        var dispatch = dispatcher.DispatchAsync(cancellationToken: Token).AsTask();

        (await time.NextTimerAsync(Token)).Fire();

        var result = await dispatch;

        // Assert
        time.DueTimes.Should().Contain(TimeSpan.FromSeconds(3));
        result.Failed.Should().Be(1);
    }

    [Fact]
    public async Task Should_log_an_unconfirmed_external_success_with_its_stable_message_id()
    {
        // Arrange
        var message = TestData.Message();

        ArrangeMessages(message);

        var logger = Substitute.For<ILogger<OutboxDispatcher>>();

        logger.IsEnabled(LogLevel.Error).Returns(true);

        var exception = new IOException("confirmation unavailable");

        _persistence.CompleteAsync(
            message.Id,
            Arg.Is<Guid>(leaseToken => leaseToken == message.LeaseToken!.Value),
            Arg.Is<DateTime>(now => now == _clock.Now.UtcDateTime),
            Arg.Is<DateTime>(expires => expires == _clock.Now.UtcDateTime + _options.ProcessedRetention),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(_ => ValueTask.FromException<bool>(exception));

        var dispatcher = _dispatchers.Create(_persistence, _transport, _options, _clock, logger);

        // Act
        var result = await dispatcher.DispatchAsync(cancellationToken: Token);

        // Assert
        result.LostLeases.Should().Be(1);

        var log = logger.ReceivedCalls().Should().ContainSingle(call => call.GetMethodInfo().Name == nameof(ILogger.Log))
            .Subject.GetArguments();

        log[0].Should().Be(LogLevel.Error);
        log[1].Should().Be(new EventId(1003, "ConfirmationFailed"));
        log[2]!.ToString().Should().Contain(message.Id.ToString()).And.Contain("duplicated");
        log[3].Should().BeSameAs(exception);
        await _transport.Received(1).PublishAsync(
            message,
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled));
    }
}
