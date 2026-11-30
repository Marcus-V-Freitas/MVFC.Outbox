using System.Threading.Channels;
using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Logging;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Tests.Support;
using MVFC.Outbox.Transport;
using NSubstitute;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class OutboxReliabilityTests
{
    private readonly IOutboxStore store = Substitute.For<IOutboxStore>();
    private readonly IOutboxTransport transport = Substitute.For<IOutboxTransport>();
    private readonly OutboxOptions options = TestData.Options();
    private readonly FixedTimeProvider clock = new();
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private OutboxDispatcher Create() => new(store, transport, options, clock,
        new(options, new Random(123)), NullLogger<OutboxDispatcher>.Instance);

    private void ArrangeMessages(params OutboxMessage[] messages)
    {
        Queue<OutboxMessage> pending = new(messages);
        foreach (var message in messages)
        {
            message.LeaseToken = Guid.NewGuid();
            message.LeaseUntilUtc = clock.Now.UtcDateTime + options.LeaseDuration;
        }
        store.ClaimAsync(Arg.Any<DateTime>(), Arg.Any<TimeSpan>(), Arg.Any<int>(), false, Arg.Any<CancellationToken>())
            .Returns(call => ValueTask.FromResult<IReadOnlyList<OutboxMessage>>(
                Enumerable.Range(0, Math.Min(call.ArgAt<int>(2), pending.Count)).Select(_ => pending.Dequeue()).ToArray()));
        store.CompleteAsync(Arg.Any<Guid>(), Arg.Any<Guid>(), Arg.Any<DateTime>(), Arg.Any<DateTime>(), Arg.Any<CancellationToken>()).Returns(true);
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
        TaskCompletionSource release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        transport.PublishAsync(slow, Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(new ValueTask(release.Task));
        transport.PublishAsync(fast, Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(_ =>
        {
            if (!cancelledDuringConfirmation)
                stopping.Cancel();

            return ValueTask.CompletedTask;
        });
        store.CompleteAsync(fast.Id, Arg.Any<Guid>(), Arg.Any<DateTime>(), Arg.Any<DateTime>(), Arg.Any<CancellationToken>())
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
        await transport.Received(2).PublishAsync(Arg.Any<OutboxMessage>(), Arg.Any<string>(), Arg.Any<CancellationToken>());
        await store.DidNotReceive().FailAsync(Arg.Any<Guid>(), Arg.Any<Guid>(), Arg.Any<DateTime>(),
            Arg.Any<DateTime>(), Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<CancellationToken>());
        await store.Received(1).ClaimAsync(Arg.Any<DateTime>(), Arg.Any<TimeSpan>(), Arg.Any<int>(), false, Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Should_not_start_a_transport_operation_when_shutdown_occurs_during_reservation()
    {
        // Arrange
        var message = TestData.Message();
        message.LeaseToken = Guid.NewGuid();
        using var stopping = CancellationTokenSource.CreateLinkedTokenSource(Token);
        store.ClaimAsync(Arg.Any<DateTime>(), Arg.Any<TimeSpan>(), Arg.Any<int>(), false, Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                stopping.Cancel();
                return ValueTask.FromResult<IReadOnlyList<OutboxMessage>>([message]);
            });

        // Act
        var act = async () => await Create().DispatchAsync(cancellationToken: stopping.Token);

        // Assert
        await act.Should().ThrowAsync<OperationCanceledException>();
        await transport.DidNotReceive().PublishAsync(Arg.Any<OutboxMessage>(), Arg.Any<string>(), Arg.Any<CancellationToken>());
        await store.DidNotReceive().CompleteAsync(Arg.Any<Guid>(), Arg.Any<Guid>(), Arg.Any<DateTime>(), Arg.Any<DateTime>(), Arg.Any<CancellationToken>());
    }

    [Theory]
    [InlineData(1)]
    [InlineData(10)]
    public async Task Should_process_a_full_batch_without_exceeding_the_independent_limit(int parallelism)
    {
        // Arrange
        options.BatchSize = 100;
        options.MaxDegreeOfParallelism = parallelism;
        ArrangeMessages(Enumerable.Range(0, 100).Select(_ => TestData.Message()).ToArray());
        var starts = Channel.CreateUnbounded<TaskCompletionSource>();
        var active = 0;
        var maximum = 0;
        async Task ExecuteAsync()
        {
                var current = Interlocked.Increment(ref active);
                Interlocked.Exchange(ref maximum, Math.Max(maximum, current));
                TaskCompletionSource finish = new(TaskCreationOptions.RunContinuationsAsynchronously);
                starts.Writer.TryWrite(finish);
                await finish.Task;
                Interlocked.Decrement(ref active);
        }
        transport.PublishAsync(Arg.Any<OutboxMessage>(), Arg.Any<string>(), Arg.Any<CancellationToken>())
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
        await store.DidNotReceive().ClaimAsync(Arg.Any<DateTime>(), Arg.Any<TimeSpan>(),
            Arg.Is<int>(count => count > parallelism), Arg.Any<bool>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Should_confirm_a_fast_message_while_another_message_is_still_blocked()
    {
        // Arrange
        var fast = TestData.Message();
        var slow = TestData.Message();
        ArrangeMessages(fast, slow);
        TaskCompletionSource release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource confirmed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        transport.PublishAsync(slow, Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(new ValueTask(release.Task));
        store.CompleteAsync(fast.Id, Arg.Any<Guid>(), Arg.Any<DateTime>(), Arg.Any<DateTime>(), Arg.Any<CancellationToken>())
            .Returns(_ => { confirmed.SetResult(); return true; });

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
        store.CompleteAsync(first.Id, Arg.Any<Guid>(), Arg.Any<DateTime>(), Arg.Any<DateTime>(), Arg.Any<CancellationToken>())
            .Returns(_ => ValueTask.FromException<bool>(new IOException("confirmation unavailable")));

        // Act
        var act = async () => await Create().DispatchAsync(cancellationToken: Token);

        // Assert
        await act.Should().ThrowAsync<IOException>();
        await transport.Received(1).PublishAsync(first, Arg.Any<string>(), Arg.Any<CancellationToken>());
        await transport.Received(1).PublishAsync(second, Arg.Any<string>(), Arg.Any<CancellationToken>());
        await store.Received(1).CompleteAsync(second.Id, Arg.Any<Guid>(), Arg.Any<DateTime>(), Arg.Any<DateTime>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Should_await_actual_termination_when_an_operation_ignores_cancellation()
    {
        // Arrange
        options.MaxDegreeOfParallelism = 1;
        ManualTimeProvider time = new();
        var message = TestData.Message();
        ArrangeMessages(message);
        TaskCompletionSource release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        transport.PublishAsync(message, Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(new ValueTask(release.Task));
        store.FailAsync(message.Id, Arg.Any<Guid>(), Arg.Any<DateTime>(), Arg.Any<DateTime>(),
            nameof(TaskCanceledException), false, Arg.Any<CancellationToken>()).Returns(true);
        OutboxDispatcher dispatcher = new(store, transport, options, time,
            new(options, new Random(123)), NullLogger<OutboxDispatcher>.Instance);

        // Act
        var dispatch = dispatcher.DispatchAsync(cancellationToken: Token).AsTask();
        (await time.NextTimerAsync(Token)).Fire();
        var endedBeforeOperation = dispatch.IsCompleted;
        release.SetResult();
        var result = await dispatch;

        // Assert
        result.Processed.Should().Be(1);
        endedBeforeOperation.Should().BeFalse();
        await transport.Received(1).PublishAsync(message, Arg.Any<string>(), Arg.Any<CancellationToken>());
        await store.Received(1).CompleteAsync(message.Id, message.LeaseToken!.Value, Arg.Any<DateTime>(), Arg.Any<DateTime>(), Arg.Any<CancellationToken>());
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void Should_reject_nonpositive_parallelism(int value)
    {
        // Arrange
        options.MaxDegreeOfParallelism = value;

        // Act
        var act = options.Validate;

        // Assert
        act.Should().Throw<InvalidOperationException>();
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void Should_reject_nonpositive_backlog_sampling_intervals(int seconds)
    {
        // Arrange
        options.BacklogSamplingInterval = TimeSpan.FromSeconds(seconds);

        // Act
        var act = options.Validate;

        // Assert
        act.Should().Throw<InvalidOperationException>().WithMessage("*BacklogSamplingInterval*");
    }

    [Fact]
    public async Task Should_not_execute_work_when_the_confirmation_margin_has_consumed_the_lease()
    {
        // Arrange
        var message = TestData.Message();
        ArrangeMessages(message);
        message.LeaseUntilUtc = clock.Now.UtcDateTime + options.ConfirmationTimeout;

        // Act
        var result = await Create().DispatchAsync(cancellationToken: Token);

        // Assert
        result.LostLeases.Should().Be(1);
        await transport.DidNotReceive().PublishAsync(Arg.Any<OutboxMessage>(), Arg.Any<string>(), Arg.Any<CancellationToken>());
        await store.Received(1).FailAsync(message.Id, message.LeaseToken!.Value, Arg.Any<DateTime>(),
            Arg.Any<DateTime>(), "LeaseBudgetExhausted", false, Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Should_shorten_the_execution_deadline_to_fit_the_remaining_lease()
    {
        // Arrange
        ManualTimeProvider time = new();
        var message = TestData.Message();
        ArrangeMessages(message);
        message.LeaseUntilUtc = time.Now.UtcDateTime + options.ConfirmationTimeout + TimeSpan.FromSeconds(3);
        transport.PublishAsync(message, Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(call => new ValueTask(Task.Delay(Timeout.InfiniteTimeSpan, call.ArgAt<CancellationToken>(2))));
        store.FailAsync(message.Id, Arg.Any<Guid>(), Arg.Any<DateTime>(), Arg.Any<DateTime>(),
            "ExecutionTimeout", false, Arg.Any<CancellationToken>()).Returns(true);
        OutboxDispatcher dispatcher = new(store, transport, options, time,
            new(options, new Random(123)), NullLogger<OutboxDispatcher>.Instance);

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
        IOException exception = new("confirmation unavailable");
        store.CompleteAsync(message.Id, Arg.Any<Guid>(), Arg.Any<DateTime>(), Arg.Any<DateTime>(), Arg.Any<CancellationToken>())
            .Returns(_ => ValueTask.FromException<bool>(exception));
        OutboxDispatcher dispatcher = new(store, transport, options, clock, new(options, new Random(123)), logger);

        // Act
        var act = async () => await dispatcher.DispatchAsync(cancellationToken: Token);

        // Assert
        await act.Should().ThrowAsync<IOException>();
        var log = logger.ReceivedCalls().Should().ContainSingle(call => call.GetMethodInfo().Name == nameof(ILogger.Log))
            .Subject.GetArguments();
        log[0].Should().Be(LogLevel.Error);
        log[1].Should().Be(new EventId(1003, "ConfirmationFailed"));
        log[2]!.ToString().Should().Contain(message.Id.ToString()).And.Contain("duplicated");
        log[3].Should().BeSameAs(exception);
        await transport.Received(1).PublishAsync(message, Arg.Any<string>(), Arg.Any<CancellationToken>());
    }
}
