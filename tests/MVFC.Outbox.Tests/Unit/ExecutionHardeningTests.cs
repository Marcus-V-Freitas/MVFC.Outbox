using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Tests.Support;
using NSubstitute;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class ExecutionHardeningTests
{
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Should_support_explicitly_disabled_renewal_and_the_default_renewal_interval(bool renewal)
    {
        // Arrange
        await using var harness = new ExecutionHarness();

        harness.Options.EnableLeaseRenewal = renewal;
        harness.Options.LeaseRenewalInterval = null;
        harness.Options.PublishTimeout = TimeSpan.FromSeconds(10);

        var message = TestData.Message();

        await harness.StageAsync(message);

        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        harness.Transport.PublishAsync(
            Arg.Is<OutboxMessage>(published => published.Id == message.Id && published.EventType == message.EventType),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(new ValueTask(release.Task));

        await using var scope = harness.Provider.CreateAsyncScope();

        // Act
        var dispatch = scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token).AsTask();

        if (renewal)
        {
            await harness.TimerAsync(due => due == harness.Options.PublishTimeout);
            (await harness.TimerAsync(due => due == harness.Options.LeaseDuration / 3)).Fire();
            await harness.TimerAsync(due => due == harness.Options.LeaseDuration / 3);
        }

        release.SetResult();

        var result = await dispatch;

        // Assert
        result.Processed.Should().Be(1);
        harness.Probe.Calls.Count(call => call == "renew").Should().Be(renewal ? 2 : 0);
    }

    [Fact]
    public async Task Should_preserve_already_confirmed_results_when_the_next_reservation_fails()
    {
        // Arrange
        await using var harness = new ExecutionHarness();

        harness.Options.MaxDegreeOfParallelism = 1;

        var first = TestData.Message(1);

        var second = TestData.Message();

        await harness.StageAsync(first, second);

        var claims = 0;

        harness.Probe.Before = (operation, _, _) =>
        {
            if (operation == "claim" && Interlocked.Increment(ref claims) == 2)
                throw new IOException("reservation unavailable");

            return Task.CompletedTask;
        };

        await using var scope = harness.Provider.CreateAsyncScope();

        // Act
        var act = async () => await scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token);

        // Assert
        await act.Should().ThrowAsync<IOException>();
        (await harness.ReadAsync(first.Id)).Status.Should().Be(OutboxStatus.Processed);
        (await harness.ReadAsync(second.Id)).RetryCount.Should().Be(0);
        await harness.Transport.Received(1).PublishAsync(
            Arg.Is<OutboxMessage>(published => published.Id == first.Id && published.EventType == first.EventType),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled));
    }

    [Fact]
    public async Task Should_refill_a_free_slot_while_another_operation_is_still_running()
    {
        // Arrange
        await using var harness = new ExecutionHarness();

        var slow = TestData.Message(10);

        var fast = TestData.Message(5);

        var third = TestData.Message();

        await harness.StageAsync(slow, fast, third);

        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        harness.Transport.PublishAsync(
            Arg.Is<OutboxMessage>(message => message.Id == slow.Id),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(new ValueTask(release.Task));
        harness.Transport.PublishAsync(
            Arg.Is<OutboxMessage>(message => message.Id == third.Id),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(_ =>
            {
                started.SetResult();

                return ValueTask.CompletedTask;
            });

        await using var scope = harness.Provider.CreateAsyncScope();

        // Act
        var dispatch = scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token).AsTask();

        await started.Task.WaitAsync(Token);

        var waitingForSlow = !dispatch.IsCompleted;

        release.SetResult();

        var result = await dispatch;

        // Assert
        waitingForSlow.Should().BeTrue();
        result.Processed.Should().Be(3);
        result.LostLeases.Should().Be(0);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task Should_retry_only_confirmation_and_reconcile_a_lost_response(bool committed, bool executionFailed)
    {
        // Arrange
        await using var harness = new ExecutionHarness();

        harness.Options.InitialRetryDelay = TimeSpan.FromMinutes(10);

        var message = TestData.Message();

        await harness.StageAsync(message);

        if (executionFailed)
            harness.Transport.PublishAsync(
                Arg.Is<OutboxMessage>(published => published.Id == message.Id && published.EventType == message.EventType),
                Arg.Is<string>(topic => topic == "orders-created"),
                Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
                .Returns(ValueTask.FromException(new IOException("execution failed")));

        var failures = 0;

        var failed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        Task FailOnce(string operation, Guid id, CancellationToken token)
        {
            if (operation == (executionFailed ? "fail" : "complete") && Interlocked.Increment(ref failures) == 1)
            {
                failed.SetResult();
                throw new IOException("persistence response lost");
            }

            return Task.CompletedTask;
        }

        if (committed)
            harness.Probe.After = FailOnce;
        else
            harness.Probe.Before = FailOnce;

        await using var scope = harness.Provider.CreateAsyncScope();

        // Act
        var dispatch = scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token).AsTask();

        await failed.Task.WaitAsync(Token);
        (await harness.TimerAsync(due => due >= TimeSpan.FromMilliseconds(125) && due <= TimeSpan.FromMilliseconds(250))).Fire();

        var result = await dispatch;

        var saved = await harness.ReadAsync(message.Id);

        // Assert
        (result.Processed + result.Failed).Should().Be(1);
        result.LostLeases.Should().Be(0);
        saved.Status.Should().Be(executionFailed ? OutboxStatus.Error : OutboxStatus.Processed);
        saved.RetryCount.Should().Be(executionFailed ? 1 : 0);
        saved.ExpiresAtUtc.HasValue.Should().Be(!executionFailed);
        await harness.Transport.Received(1).PublishAsync(
            Arg.Is<OutboxMessage>(published => published.Id == message.Id && published.EventType == message.EventType),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled));
        harness.Probe.Calls.Count(call => call == (executionFailed ? "fail" : "complete")).Should().Be(committed ? 1 : 2);
    }

    [Fact]
    public async Task Should_renew_beyond_the_original_lease_without_incrementing_attempts()
    {
        // Arrange
        await using var harness = new ExecutionHarness();

        var message = TestData.Message();

        await harness.StageAsync(message);

        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        harness.Transport.PublishAsync(
            Arg.Is<OutboxMessage>(published => published.Id == message.Id && published.EventType == message.EventType),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(new ValueTask(release.Task));

        await using var scope = harness.Provider.CreateAsyncScope();

        var dispatch = scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token).AsTask();

        // Act
        var heartbeat = await harness.TimerAsync(due => due == harness.Options.LeaseRenewalInterval);

        for (var i = 0; i < 4; i++)
        {
            harness.Clock.Now += TimeSpan.FromSeconds(10);
            heartbeat.Fire();
            heartbeat = await harness.TimerAsync(due => due == harness.Options.LeaseRenewalInterval);
        }

        var renewed = await harness.ReadAsync(message.Id);

        release.SetResult();

        var result = await dispatch;

        // Assert
        renewed.LeaseUntilUtc.Should().BeAfter(FixedTimeProvider.Initial.UtcDateTime + harness.Options.LeaseDuration);
        renewed.RetryCount.Should().Be(0);
        renewed.ExpiresAtUtc.Should().BeNull();
        result.Processed.Should().Be(1);
    }

    [Fact]
    public async Task Should_cancel_execution_after_ownership_is_lost_without_overwriting_the_new_owner()
    {
        // Arrange
        await using var harness = new ExecutionHarness();

        var message = TestData.Message();

        await harness.StageAsync(message);

        var replacement = Guid.NewGuid();

        harness.Probe.Before = async (operation, id, token) =>
        {
            if (operation != "renew")
                return;

            await using var competitor = harness.Provider.CreateAsyncScope();

            var context = competitor.ServiceProvider.GetRequiredService<OutboxDbContext>();

            var current = await context.Messages.SingleAsync(token);

            current.LeaseToken = replacement;
            current.Version++;
            await context.SaveChangesAsync(token);
        };
        harness.Transport.PublishAsync(
            Arg.Is<OutboxMessage>(published => published.Id == message.Id && published.EventType == message.EventType),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(call => new ValueTask(Task.Delay(Timeout.InfiniteTimeSpan, call.ArgAt<CancellationToken>(2))));

        await using var scope = harness.Provider.CreateAsyncScope();

        // Act
        var dispatch = scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token).AsTask();

        (await harness.TimerAsync(due => due == harness.Options.LeaseRenewalInterval)).Fire();

        var result = await dispatch;

        var saved = await harness.ReadAsync(message.Id);

        // Assert
        result.LostLeases.Should().Be(1);
        saved.LeaseToken.Should().Be(replacement);
        saved.RetryCount.Should().Be(0);
        harness.Probe.Calls.Should().NotContain("complete").And.NotContain("fail");
    }

    [Fact]
    public async Task Should_recover_a_transient_heartbeat_failure_within_the_lease_margin()
    {
        // Arrange
        await using var harness = new ExecutionHarness();

        harness.Options.InitialRetryDelay = TimeSpan.FromMinutes(10);

        var message = TestData.Message();

        await harness.StageAsync(message);

        var attempts = 0;

        harness.Probe.Before = (operation, _, _) =>
        {
            if (operation == "renew" && Interlocked.Increment(ref attempts) == 1)
                throw new IOException("temporary renewal outage");

            return Task.CompletedTask;
        };

        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        harness.Transport.PublishAsync(
            Arg.Is<OutboxMessage>(published => published.Id == message.Id && published.EventType == message.EventType),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(new ValueTask(release.Task));

        await using var scope = harness.Provider.CreateAsyncScope();

        // Act
        var dispatch = scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token).AsTask();

        (await harness.TimerAsync(due => due == harness.Options.LeaseRenewalInterval)).Fire();
        (await harness.TimerAsync(due => due >= TimeSpan.FromMilliseconds(125) && due <= TimeSpan.FromMilliseconds(250))).Fire();
        await harness.TimerAsync(due => due == harness.Options.LeaseRenewalInterval);
        release.SetResult();

        var result = await dispatch;

        // Assert
        attempts.Should().BeGreaterThanOrEqualTo(2);
        result.Processed.Should().Be(1);
        (await harness.ReadAsync(message.Id)).RetryCount.Should().Be(0);
    }

    [Fact]
    public async Task Should_confirm_definitive_success_during_shutdown_without_new_claims()
    {
        // Arrange
        await using var harness = new ExecutionHarness();

        var message = TestData.Message();

        await harness.StageAsync(message);

        using var stopping = CancellationTokenSource.CreateLinkedTokenSource(Token);

        harness.Transport.PublishAsync(
            Arg.Is<OutboxMessage>(published => published.Id == message.Id && published.EventType == message.EventType),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(_ =>
            {
                stopping.Cancel();

                return ValueTask.CompletedTask;
            });

        await using var scope = harness.Provider.CreateAsyncScope();

        // Act
        var act = async () => await scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: stopping.Token);

        await act.Should().ThrowAsync<OperationCanceledException>();

        var saved = await harness.ReadAsync(message.Id);

        // Assert
        saved.Status.Should().Be(OutboxStatus.Processed);
        saved.ExpiresAtUtc.Should().Be(saved.ProcessedAtUtc + harness.Options.ProcessedRetention);
        harness.Probe.Calls.Count(call => call == "claim").Should().Be(1);
    }

    [Theory]
    [InlineData(OutboxFailureKind.Permanent, true)]
    [InlineData(OutboxFailureKind.Transient, false)]
    [InlineData(OutboxFailureKind.Uncertain, false)]
    public async Task Should_apply_optional_failure_classification(OutboxFailureKind kind, bool terminal)
    {
        // Arrange
        await using var harness = new ExecutionHarness();

        harness.Options.FailureClassifier = _ => kind;

        var message = TestData.Message();

        await harness.StageAsync(message);
        harness.Transport.PublishAsync(
            Arg.Is<OutboxMessage>(published => published.Id == message.Id && published.EventType == message.EventType),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(ValueTask.FromException(new IOException("execution failure")));

        await using var scope = harness.Provider.CreateAsyncScope();

        // Act
        var result = await scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token);

        var saved = await harness.ReadAsync(message.Id);

        // Assert
        result.Failed.Should().Be(1);
        saved.IsTerminal.Should().Be(terminal);
        saved.RetryCount.Should().Be(1);
        saved.ExpiresAtUtc.Should().BeNull();
    }
}
