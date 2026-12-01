using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Tests.Support;
using MVFC.Outbox.Transport;
using NSubstitute;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class OutboxWorkerTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Should_reserve_retry_cycles_run_cleanup_and_stop_without_sleeping(bool cleanupDue)
    {
        // Arrange
        var persistence = Substitute.For<IOutboxExecutionPersistence>();

        var clock = new ManualTimeProvider();

        var options = TestData.Options();

        options.MaxDegreeOfParallelism = 1;
        options.FreshBatchesBeforeRetry = 1;
        options.CleanupInterval = cleanupDue ? options.PollInterval : TimeSpan.FromMinutes(5);

        foreach (var retriesFirst in new[] { false, true })
        {
            persistence.ClaimAsync(Arg.Is<DateTime>(now => now >= clock.Now.UtcDateTime), options.LeaseDuration, 1,
                retriesFirst, Arg.Is<CancellationToken>(token => token.CanBeCanceled))
                .Returns(Array.Empty<OutboxMessage>());
        }

        await using var provider = Provider(persistence, options, clock);

        using var worker = new OutboxWorker(provider.GetRequiredService<IServiceScopeFactory>(), options, clock, NullLogger<OutboxWorker>.Instance);

        // Act
        await worker.StartAsync(TestContext.Current.CancellationToken);

        var first = await clock.NextTimerAsync(TestContext.Current.CancellationToken);

        var maintenance = await clock.NextTimerAsync(TestContext.Current.CancellationToken);

        clock.Now += options.PollInterval;

        foreach (var timer in new[] { first, maintenance })
        {
            if (timer.DueTime == options.PollInterval)
                timer.Fire();
        }

        await clock.NextTimerAsync(TestContext.Current.CancellationToken);

        if (cleanupDue)
            await clock.NextTimerAsync(TestContext.Current.CancellationToken);

        await worker.StopAsync(TestContext.Current.CancellationToken);

        // Assert
        await persistence.Received(1).ClaimAsync(Arg.Is<DateTime>(x => x == FixedTimeProvider.Initial.UtcDateTime),
            options.LeaseDuration, 1, false, Arg.Is<CancellationToken>(x => x.CanBeCanceled));
        await persistence.Received(1).ClaimAsync(clock.Now.UtcDateTime, options.LeaseDuration, 1, true,
            Arg.Is<CancellationToken>(x => x.CanBeCanceled));
        await persistence.Received(cleanupDue ? 2 : 1).DeleteExpiredAsync(Arg.Is<DateTime>(x => x >= FixedTimeProvider.Initial.UtcDateTime),
            options.CleanupBatchSize, Arg.Is<CancellationToken>(x => x.CanBeCanceled));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Should_continue_after_a_failed_cycle(bool operationCancelled)
    {
        // Arrange
        var persistence = Substitute.For<IOutboxExecutionPersistence>();

        var clock = new ManualTimeProvider();

        var options = TestData.Options();

        options.MaxDegreeOfParallelism = 1;

        Exception failure = operationCancelled ? new OperationCanceledException("individual operation cancelled") : new IOException("database unavailable");

        persistence.ClaimAsync(clock.Now.UtcDateTime, options.LeaseDuration, 1, false,
            Arg.Is<CancellationToken>(x => x.CanBeCanceled))
            .Returns(_ => ValueTask.FromException<IReadOnlyList<OutboxMessage>>(failure));

        await using var provider = Provider(persistence, options, clock);

        using var worker = new OutboxWorker(provider.GetRequiredService<IServiceScopeFactory>(), options, clock, NullLogger<OutboxWorker>.Instance);

        // Act
        await worker.StartAsync(TestContext.Current.CancellationToken);

        var timer = await PollingTimerAsync(clock, options);

        timer.Fire();
        await PollingTimerAsync(clock, options);
        await worker.StopAsync(TestContext.Current.CancellationToken);

        // Assert
        await persistence.Received(2).ClaimAsync(clock.Now.UtcDateTime, options.LeaseDuration, 1, false,
            Arg.Is<CancellationToken>(x => x.CanBeCanceled));
        worker.ExecuteTask!.IsCompletedSuccessfully.Should().BeTrue();
    }

    [Fact]
    public async Task Should_log_a_failed_cycle_and_resume_processing_on_the_next_poll()
    {
        // Arrange
        var persistence = Substitute.For<IOutboxExecutionPersistence>();

        var logger = Substitute.For<ILogger<OutboxWorker>>();

        logger.IsEnabled(LogLevel.Error).Returns(true);

        var clock = new ManualTimeProvider();

        var options = TestData.Options();

        options.MaxDegreeOfParallelism = 1;

        var exception = new IOException("database unavailable");

        persistence.ClaimAsync(clock.Now.UtcDateTime, options.LeaseDuration, 1, false,
                Arg.Is<CancellationToken>(token => token.CanBeCanceled))
            .Returns(_ => ValueTask.FromException<IReadOnlyList<OutboxMessage>>(exception),
                _ => ValueTask.FromResult<IReadOnlyList<OutboxMessage>>([]));

        await using var provider = Provider(persistence, options, clock);

        using var worker = new OutboxWorker(provider.GetRequiredService<IServiceScopeFactory>(), options, clock, logger);

        // Act
        await worker.StartAsync(TestContext.Current.CancellationToken);

        var timer = await PollingTimerAsync(clock, options);

        timer.Fire();
        await PollingTimerAsync(clock, options);
        await worker.StopAsync(TestContext.Current.CancellationToken);

        // Assert
        var log = logger.ReceivedCalls().Should().ContainSingle(call => call.GetMethodInfo().Name == nameof(ILogger.Log))
            .Subject.GetArguments();

        log[0].Should().Be(LogLevel.Error);
        log[1].Should().Be(new EventId(1002, "CycleFailed"));
        log[2]!.ToString().Should().Be("The Outbox processing cycle failed; the next cycle will retry.");
        log[3].Should().BeSameAs(exception);
        await persistence.Received(2).ClaimAsync(clock.Now.UtcDateTime, options.LeaseDuration, 1, false,
            Arg.Is<CancellationToken>(token => token.CanBeCanceled));
        await persistence.Received(1).DeleteExpiredAsync(clock.Now.UtcDateTime, options.CleanupBatchSize,
            Arg.Is<CancellationToken>(token => token.CanBeCanceled));
        worker.ExecuteTask!.IsCompletedSuccessfully.Should().BeTrue();
    }

    [Fact]
    public async Task Should_stop_when_a_pending_database_operation_is_cancelled()
    {
        // Arrange
        var persistence = Substitute.For<IOutboxExecutionPersistence>();

        var clock = new ManualTimeProvider();

        var options = TestData.Options();

        options.MaxDegreeOfParallelism = 1;

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        persistence.ClaimAsync(clock.Now.UtcDateTime, options.LeaseDuration, 1, false,
            Arg.Is<CancellationToken>(x => x.CanBeCanceled)).Returns(call =>
            {
                entered.TrySetResult();

                return new ValueTask<IReadOnlyList<OutboxMessage>>(WaitForCancellationAsync(call.ArgAt<CancellationToken>(4)));
            });

        await using var provider = Provider(persistence, options, clock);

        using var worker = new OutboxWorker(provider.GetRequiredService<IServiceScopeFactory>(), options, clock, NullLogger<OutboxWorker>.Instance);

        // Act
        await worker.StartAsync(TestContext.Current.CancellationToken);
        await entered.Task.WaitAsync(TestContext.Current.CancellationToken);
        await worker.StopAsync(TestContext.Current.CancellationToken);

        // Assert
        worker.ExecuteTask!.IsCompletedSuccessfully.Should().BeTrue();
    }

    private static async Task<IReadOnlyList<OutboxMessage>> WaitForCancellationAsync(CancellationToken token)
    {
        await Task.Delay(Timeout.InfiniteTimeSpan, token);

        return [];
    }

    private static async Task<ManualTimer> PollingTimerAsync(ManualTimeProvider clock, OutboxOptions options)
    {
        var timer = await clock.NextTimerAsync(TestContext.Current.CancellationToken);

        while (timer.DueTime >= options.CleanupInterval)
            timer = await clock.NextTimerAsync(TestContext.Current.CancellationToken);

        return timer;
    }

    private static ServiceProvider Provider(IOutboxPersistence persistence, OutboxOptions options, TimeProvider clock)
    {
        var services = new ServiceCollection();

        services.AddDbContext<OutboxDbContext>(x => x.UseInMemoryDatabase(Guid.NewGuid().ToString()));
        services.AddSingleton(clock);
        services.AddSingleton(Substitute.For<IOutboxTransport>());
        services.AddOutbox(new ConfigurationBuilder().Build(), builder =>
        {
            builder.Options.Topics = options.Topics;
            builder.UsePersistence<EntityFrameworkOutboxPersistence<OutboxDbContext>>();
        });
        services.AddSingleton(options);
        services.AddSingleton(persistence);

        return services.BuildServiceProvider();
    }
}
