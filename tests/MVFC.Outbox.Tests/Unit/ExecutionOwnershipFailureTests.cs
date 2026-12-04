using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Tests.Support;
using NSubstitute;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class ExecutionOwnershipFailureTests
{
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Should_cancel_an_inflight_renewal_or_reconciliation_when_the_drain_budget_expires(bool reading)
    {
        // Arrange
        await using var harness = new ExecutionHarness();

        var message = TestData.Message();

        await harness.StageAsync(message);

        using var stopping = CancellationTokenSource.CreateLinkedTokenSource(Token);

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        harness.Transport.PublishAsync(
            Arg.Is<OutboxMessage>(published => published.Id == message.Id && published.EventType == message.EventType),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(call => new ValueTask(Task.Delay(Timeout.InfiniteTimeSpan, call.ArgAt<CancellationToken>(2))));
        harness.Probe.Before = async (operation, _, token) =>
        {
            if (reading && operation == "renew")
                throw new IOException("renewal response unknown");

            if (operation != (reading ? "read" : "renew"))
                return;

            entered.SetResult();
            await Task.Delay(Timeout.InfiniteTimeSpan, token);
        };

        await using var scope = harness.Provider.CreateAsyncScope();

        // Act
        var dispatch = scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: stopping.Token).AsTask();

        (await harness.TimerAsync(due => due == harness.Options.LeaseRenewalInterval)).Fire();
        await entered.Task.WaitAsync(Token);
        stopping.Cancel();
        (await harness.TimerAsync(due => due == harness.Options.ShutdownDrainTimeout)).Fire();

        var act = async () => await dispatch;

        // Assert
        await act.Should().ThrowAsync<OperationCanceledException>();
        harness.Probe.Calls.Should().NotContain("complete").And.NotContain("fail");
        harness.Probe.Before = null;
        (await harness.ReadAsync(message.Id)).RetryCount.Should().Be(0);
    }

    [Theory(Timeout = 10000)]
    [InlineData(1)]
    [InlineData(3)]
    public async Task Should_stop_renewing_at_the_configured_attempt_limit_without_an_extra_delay(int attempts)
    {
        // Arrange
        var cancellationToken = TestContext.Current.CancellationToken;

        await using var harness = new ExecutionHarness();

        harness.Options.ConfirmationRetryAttempts = attempts;

        var message = TestData.Message();

        await harness.StageAsync(message);
        harness.Transport.PublishAsync(
            Arg.Is<OutboxMessage>(published => published.Id == message.Id && published.EventType == message.EventType),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(call => new ValueTask(Task.Delay(Timeout.InfiniteTimeSpan, call.ArgAt<CancellationToken>(2))));
        harness.Probe.Before = (operation, _, _) =>
        {
            if (operation == "renew")
                throw new IOException("renewal unavailable");

            return Task.CompletedTask;
        };

        await using var scope = harness.Provider.CreateAsyncScope();

        // Act
        var dispatch = scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: cancellationToken).AsTask();

        (await harness.TimerAsync(due => due == harness.Options.LeaseRenewalInterval)).Fire();

        for (var attempt = 1; attempt < attempts; attempt++)
            (await harness.TimerAsync(due => due >= TimeSpan.FromMilliseconds(125) && due <= TimeSpan.FromMilliseconds(500))).Fire();

        var result = await dispatch;

        // Assert
        harness.Probe.Calls.Count(call => call == "renew").Should().Be(attempts);
        harness.Probe.Calls.Should().NotContain("complete").And.NotContain("fail");
        result.LostLeases.Should().Be(1);
        (await harness.ReadAsync(message.Id)).RetryCount.Should().Be(0);
    }

    [Theory]
    [InlineData("missing")]
    [InlineData("replaced")]
    [InlineData("released")]
    [InlineData("expired")]
    [InlineData("unreadable")]
    [InlineData("unreadable-expired")]
    [InlineData("exhausted")]
    [InlineData("margin")]
    [InlineData("expired-before-renewal")]
    public async Task Should_stop_execution_when_renewal_cannot_establish_safe_ownership(string scenario)
    {
        // Arrange
        await using var harness = new ExecutionHarness();

        harness.Options.ConfirmationRetryAttempts = 1;

        var message = TestData.Message();

        await harness.StageAsync(message);
        harness.Transport.PublishAsync(
            Arg.Is<OutboxMessage>(published => published.Id == message.Id && published.EventType == message.EventType),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(call => new ValueTask(Task.Delay(Timeout.InfiniteTimeSpan, call.ArgAt<CancellationToken>(2))));
        harness.Probe.Before = async (operation, id, token) =>
        {
            if (operation == "read" && scenario.StartsWith("unreadable", StringComparison.Ordinal))
            {
                if (scenario == "unreadable-expired")
                    harness.Clock.Now += TimeSpan.FromSeconds(30);

                throw new IOException("read unavailable");
            }

            if (operation != "renew")
                return;

            if (scenario is "missing" or "replaced" or "released" or "expired")
                await MutateAsync(harness, current =>
                {
                    if (scenario == "missing")
                        return true;

                    if (scenario == "replaced")
                        current.LeaseToken = Guid.NewGuid();

                    if (scenario == "released")
                        current.LeaseToken = null;

                    if (scenario == "expired")
                        current.LeaseUntilUtc = harness.Clock.Now.UtcDateTime;

                    return false;
                });

            if (scenario == "margin")
                harness.Clock.Now += harness.Options.LeaseDuration - harness.Options.ConfirmationTimeout - TimeSpan.FromMilliseconds(100);

            throw new IOException("renewal unavailable");
        };

        await using var scope = harness.Provider.CreateAsyncScope();

        // Act
        var dispatch = scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token).AsTask();

        var heartbeat = await harness.TimerAsync(due => due == harness.Options.LeaseRenewalInterval);

        if (scenario == "expired-before-renewal")
            harness.Clock.Now += harness.Options.LeaseDuration;

        heartbeat.Fire();

        var result = await dispatch;

        // Assert
        result.LostLeases.Should().Be(1);
        harness.Probe.Calls.Should().NotContain("complete").And.NotContain("fail");
        await harness.Transport.Received(1).PublishAsync(
            Arg.Is<OutboxMessage>(published => published.Id == message.Id && published.EventType == message.EventType),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled));
    }

    [Theory]
    [InlineData("missing")]
    [InlineData("expired")]
    [InlineData("renew-replaced")]
    [InlineData("complete-replaced")]
    [InlineData("fail-replaced")]
    [InlineData("infrastructure")]
    [InlineData("read-unavailable")]
    public async Task Should_bound_confirmation_recovery_and_never_overwrite_a_replaced_acquisition(string scenario)
    {
        // Arrange
        await using var harness = new ExecutionHarness();

        harness.Options.ConfirmationRetryAttempts = 1;

        var message = TestData.Message();

        await harness.StageAsync(message);
        harness.Transport.PublishAsync(
            Arg.Is<OutboxMessage>(published => published.Id == message.Id && published.EventType == message.EventType),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(_ => new ValueTask(ExecuteAsync()));
        async Task ExecuteAsync()
        {
            if (scenario == "missing")
                await MutateAsync(harness, _ => true);

            if (scenario == "expired")
                harness.Clock.Now += harness.Options.LeaseDuration;

            if (scenario == "fail-replaced")
                throw new IOException("execution failed");
        }

        harness.Probe.Before = async (operation, id, token) =>
        {
            if ((operation == "complete" && scenario == "infrastructure") || (operation == "read" && scenario == "read-unavailable"))
                throw new IOException("persistence unavailable");

            if (scenario == operation + "-replaced")
                await MutateAsync(harness, current =>
                {
                    current.LeaseToken = Guid.NewGuid();

                    return false;
                });
        };

        await using var scope = harness.Provider.CreateAsyncScope();

        // Act
        var result = await scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token);

        // Assert
        result.LostLeases.Should().Be(1);
        result.Processed.Should().Be(0);
        result.Failed.Should().Be(0);
        await harness.Transport.Received(1).PublishAsync(
            Arg.Is<OutboxMessage>(published => published.Id == message.Id && published.EventType == message.EventType),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled));
    }

    [Theory]
    [InlineData("status")]
    [InlineData("lease")]
    [InlineData("attempts")]
    [InlineData("code")]
    [InlineData("timestamp")]
    public async Task Should_not_treat_an_unrelated_error_as_a_confirmed_transition(string difference)
    {
        // Arrange
        await using var harness = new ExecutionHarness();

        var message = TestData.Message();

        await harness.StageAsync(message);
        harness.Transport.PublishAsync(
            Arg.Is<OutboxMessage>(published => published.Id == message.Id && published.EventType == message.EventType),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(_ => new ValueTask(FailAsync()));
        async Task FailAsync()
        {
            await MutateAsync(harness, current =>
            {
                current.Status = difference == "status" ? OutboxStatus.Pending : OutboxStatus.Error;
                current.LeaseToken = difference == "lease" ? Guid.NewGuid() : null;
                current.RetryCount = difference == "attempts" ? 2 : 1;
                current.Error = difference == "code" ? "different" : nameof(IOException);
                current.NextAttemptAtUtc = harness.Clock.Now.UtcDateTime.AddDays(1);

                return false;
            });
            throw new IOException("uncertain execution");
        }

        await using var scope = harness.Provider.CreateAsyncScope();

        // Act
        var result = await scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token);

        // Assert
        result.LostLeases.Should().Be(1);
        harness.Probe.Calls.Should().NotContain("complete").And.NotContain("fail");
    }

    internal static async Task MutateAsync(ExecutionHarness harness, Func<OutboxMessage, bool> remove)
    {
        await using var scope = harness.Provider.CreateAsyncScope();

        var context = scope.ServiceProvider.GetRequiredService<OutboxDbContext>();

        var message = await context.Messages.SingleAsync(Token);

        if (remove(message))
            context.Messages.Remove(message);
        else
            message.Version++;

        await context.SaveChangesAsync(Token);
    }
}
