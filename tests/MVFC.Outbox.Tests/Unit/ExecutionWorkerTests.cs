using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Tests.Support;
using NSubstitute;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class ExecutionWorkerTests
{
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Fact(Timeout = 10000)]
    public async Task Should_keep_other_slots_and_maintenance_running_beyond_batch_size_while_one_handler_is_stuck()
    {
        // Arrange
        await using var harness = new ExecutionHarness();

        harness.Options.BatchSize = 1;
        harness.Options.MaxDegreeOfParallelism = 2;

        var slow = TestData.Message(100);

        var independent = Enumerable.Range(0, 20).Select(_ => TestData.Message()).ToArray();

        var expired = TestData.Message();

        expired.Status = OutboxStatus.Processed;
        expired.ProcessedAtUtc = harness.Clock.Now.UtcDateTime.AddDays(-8);
        expired.ExpiresAtUtc = harness.Clock.Now.UtcDateTime.AddDays(-1);
        await harness.StageAsync([slow, .. independent, expired]);

        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var allConfirmed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var confirmations = 0;

        harness.Probe.After = (operation, _, _) =>
        {
            if (operation == "complete" && Interlocked.Increment(ref confirmations) == independent.Length)
                allConfirmed.SetResult();

            return Task.CompletedTask;
        };
        harness.Transport.PublishAsync(
            Arg.Is<OutboxMessage>(message => message.Id == slow.Id),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(new ValueTask(release.Task));

        using var worker = new OutboxWorker(harness.Provider.GetRequiredService<IServiceScopeFactory>(), harness.Options,
            harness.Clock, NullLogger<OutboxWorker>.Instance);

        // Act
        await worker.StartAsync(TestContext.Current.CancellationToken);
        await allConfirmed.Task.WaitAsync(TestContext.Current.CancellationToken);
        await harness.TimerAsync(due => due == harness.Options.CleanupInterval);

        await using var scope = harness.Provider.CreateAsyncScope();

        var completedBeforeRelease = await scope.ServiceProvider.GetRequiredService<OutboxDbContext>().Messages.AsNoTracking()
            .CountAsync(message => message.Status == OutboxStatus.Processed, Token);

        var stopping = worker.StopAsync(Token);

        release.SetResult();
        await stopping;

        // Assert
        completedBeforeRelease.Should().Be(20);
        harness.Probe.Calls.Should().Contain("cleanup");
        (await harness.ReadAsync(slow.Id)).Status.Should().Be(OutboxStatus.Processed);
    }

    [Fact]
    public async Task Should_bound_shutdown_without_releasing_the_slot_of_a_noncooperative_operation()
    {
        // Arrange
        await using var harness = new ExecutionHarness();

        harness.Options.MaxDegreeOfParallelism = 1;
        harness.Options.ShutdownDrainTimeout = TimeSpan.FromSeconds(3);

        var message = TestData.Message();

        await harness.StageAsync(message);

        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        harness.Transport.PublishAsync(
            Arg.Is<OutboxMessage>(published => published.Id == message.Id && published.EventType == message.EventType),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(_ =>
            {
                started.SetResult();

                return new ValueTask(release.Task);
            });

        using var worker = new OutboxWorker(harness.Provider.GetRequiredService<IServiceScopeFactory>(), harness.Options,
            harness.Clock, NullLogger<OutboxWorker>.Instance);

        // Act
        await worker.StartAsync(Token);
        await started.Task.WaitAsync(Token);

        var stopping = worker.StopAsync(Token);

        harness.Clock.Now += harness.Options.ShutdownDrainTimeout;
        (await harness.TimerAsync(due => due == harness.Options.ShutdownDrainTimeout)).Fire();
        (await harness.TimerAsync(due => due == harness.Options.ShutdownDrainTimeout)).Fire();
        await stopping;

        var stillExecuting = !worker.ExecuteTask!.IsCompleted;

        release.SetResult();
        await worker.ExecuteTask.WaitAsync(Token);

        // Assert
        stillExecuting.Should().BeTrue();
        harness.Probe.Calls.Count(call => call == "claim").Should().Be(1);

        var saved = await harness.ReadAsync(message.Id);

        saved.Status.Should().Be(OutboxStatus.Pending);
        saved.RetryCount.Should().Be(0);
        saved.LeaseToken.Should().NotBeNull();
    }

    [Fact]
    public async Task Should_back_off_infrastructure_failures_and_reset_after_recovery()
    {
        // Arrange
        await using var harness = new ExecutionHarness();

        harness.Options.MaxDegreeOfParallelism = 1;
        harness.Options.InfrastructureBackoffMax = TimeSpan.FromSeconds(4);

        var failures = 0;

        harness.Probe.Before = (operation, _, _) =>
        {
            if (operation == "claim" && Interlocked.Increment(ref failures) <= 2)
                throw new IOException("database unavailable");

            return Task.CompletedTask;
        };

        using var worker = new OutboxWorker(harness.Provider.GetRequiredService<IServiceScopeFactory>(), harness.Options,
            harness.Clock, NullLogger<OutboxWorker>.Instance);

        // Act
        await worker.StartAsync(Token);

        var first = await harness.TimerAsync(due => due >= harness.Options.PollInterval && due <= harness.Options.InfrastructureBackoffMax);

        first.Fire();

        var second = await harness.TimerAsync(due => due >= harness.Options.PollInterval && due <= harness.Options.InfrastructureBackoffMax);

        second.Fire();

        var recovered = await harness.TimerAsync(due => due == harness.Options.PollInterval);

        await worker.StopAsync(Token);

        // Assert
        first.DueTime.Should().BeGreaterThanOrEqualTo(harness.Options.PollInterval);
        second.DueTime.Should().BeLessThanOrEqualTo(harness.Options.InfrastructureBackoffMax);
        recovered.DueTime.Should().Be(harness.Options.PollInterval);
        failures.Should().Be(3);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Should_increase_idle_polling_only_up_to_the_configured_ceiling(bool explicitParallelism)
    {
        // Arrange
        await using var harness = new ExecutionHarness();

        harness.Options.MaxDegreeOfParallelism = explicitParallelism ? 1 : null;
        harness.Options.BatchSize = 1;
        harness.Options.IdlePollMax = TimeSpan.FromSeconds(4);

        using var worker = new OutboxWorker(harness.Provider.GetRequiredService<IServiceScopeFactory>(), harness.Options,
            harness.Clock, NullLogger<OutboxWorker>.Instance);

        // Act
        await worker.StartAsync(Token);

        List<TimeSpan> waits = [];

        for (var cycle = 0; cycle < 4; cycle++)
        {
            var timer = await harness.TimerAsync(due => due >= harness.Options.PollInterval && due <= harness.Options.IdlePollMax);

            waits.Add(timer.DueTime);
            timer.Fire();
        }

        await harness.TimerAsync(due => due >= harness.Options.PollInterval && due <= harness.Options.IdlePollMax);
        await worker.StopAsync(Token);

        // Assert
        waits.Should().HaveCount(4).And.OnlyContain(due => due >= harness.Options.PollInterval && due <= harness.Options.IdlePollMax);
        harness.Probe.Calls.Count(call => call == "claim").Should().Be(4 + (explicitParallelism ? 1 : 5));
    }

    [Fact]
    public async Task Should_reset_idle_polling_after_processing_new_work()
    {
        // Arrange
        await using var harness = new ExecutionHarness();

        harness.Options.MaxDegreeOfParallelism = 1;
        harness.Options.IdlePollMax = TimeSpan.FromSeconds(4);

        using var worker = new OutboxWorker(harness.Provider.GetRequiredService<IServiceScopeFactory>(), harness.Options,
            harness.Clock, NullLogger<OutboxWorker>.Instance);

        await worker.StartAsync(Token);

        for (var cycle = 0; cycle < 3; cycle++)
        {
            var idle = await harness.TimerAsync(due => due >= harness.Options.PollInterval && due <= harness.Options.IdlePollMax);

            idle.Fire();
        }

        var waiting = await harness.TimerAsync(due => due >= harness.Options.PollInterval && due <= harness.Options.IdlePollMax);

        var message = TestData.Message();

        await harness.StageAsync(message);

        // Act
        waiting.Fire();

        var resumed = await harness.TimerAsync(due => due >= harness.Options.PollInterval && due <= harness.Options.IdlePollMax);

        await worker.StopAsync(Token);

        // Assert
        (await harness.ReadAsync(message.Id)).Status.Should().Be(OutboxStatus.Processed);
        resumed.DueTime.Should().BeLessThanOrEqualTo(harness.Options.PollInterval * 2);
        harness.Probe.Calls.Count(call => call == "claim").Should().Be(6);
    }

    [Fact]
    public async Task Should_limit_cleanup_batches_without_changing_retention_eligibility()
    {
        // Arrange
        await using var harness = new ExecutionHarness();

        harness.Options.MaxDegreeOfParallelism = 1;
        harness.Options.CleanupBatchSize = 1;
        harness.Options.CleanupBatchesPerCycle = 3;

        var expired = Enumerable.Range(0, 4).Select(_ => TestData.Message()).ToArray();

        foreach (var message in expired)
        {
            message.Status = OutboxStatus.Processed;
            message.ProcessedAtUtc = harness.Clock.Now.UtcDateTime.AddDays(-8);
            message.ExpiresAtUtc = harness.Clock.Now.UtcDateTime.AddDays(-1);
        }

        var terminal = TestData.Message();

        terminal.Status = OutboxStatus.Error;
        terminal.IsTerminal = true;
        await harness.StageAsync([.. expired, terminal]);

        using var worker = new OutboxWorker(harness.Provider.GetRequiredService<IServiceScopeFactory>(), harness.Options,
            harness.Clock, NullLogger<OutboxWorker>.Instance);

        // Act
        await worker.StartAsync(Token);
        await harness.TimerAsync(due => due == harness.Options.PollInterval);
        await worker.StopAsync(Token);

        await using var scope = harness.Provider.CreateAsyncScope();

        var saved = await scope.ServiceProvider.GetRequiredService<OutboxDbContext>().Messages.AsNoTracking().ToListAsync(Token);

        // Assert
        harness.Probe.Calls.Count(call => call == "cleanup").Should().Be(3);
        saved.Should().HaveCount(2).And.Contain(message => message.Id == terminal.Id);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Should_isolate_maintenance_outage_and_cancellation(bool shutdown)
    {
        // Arrange
        await using var harness = new ExecutionHarness();

        harness.Options.MaxDegreeOfParallelism = 1;

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var recovered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var claimed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var failures = 0;

        harness.Probe.Before = async (operation, _, token) =>
        {
            if (operation == "claim")
                claimed.TrySetResult();

            if (operation != "cleanup")
                return;

            if (Interlocked.Increment(ref failures) == 1)
            {
                entered.SetResult();

                if (shutdown)
                    await Task.Delay(Timeout.InfiniteTimeSpan, token);

                throw new IOException("cleanup unavailable");
            }

            recovered.SetResult();
        };

        using var worker = new OutboxWorker(harness.Provider.GetRequiredService<IServiceScopeFactory>(), harness.Options,
            harness.Clock, NullLogger<OutboxWorker>.Instance);

        // Act
        await worker.StartAsync(Token);
        await entered.Task.WaitAsync(Token);
        await claimed.Task.WaitAsync(Token);

        if (!shutdown)
        {
            (await harness.TimerAsync(due => due > harness.Options.PollInterval && due <= harness.Options.PollInterval * 2)).Fire();
            await recovered.Task.WaitAsync(Token);
        }

        await worker.StopAsync(Token);

        // Assert
        failures.Should().Be(shutdown ? 1 : 2);
        worker.ExecuteTask!.IsCompletedSuccessfully.Should().BeTrue();
        harness.Probe.Calls.Should().Contain("claim");
    }
}
