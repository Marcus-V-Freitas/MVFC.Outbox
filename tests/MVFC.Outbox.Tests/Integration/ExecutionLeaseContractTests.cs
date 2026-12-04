using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Tests.Support;
using MVFC.Outbox.Transport;
using NSubstitute;
using Xunit;

namespace MVFC.Outbox.Tests.Integration;

[Collection("Infrastructure")]
public sealed class ExecutionLeaseContractTests(InfrastructureFixture fixture)
{
    private readonly InfrastructureFixture _fixture = fixture;

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private static DateTime Now => FixedTimeProvider.Initial.UtcDateTime;

    [Theory]
    [InlineData(ProviderKind.PostgreSql, 1)]
    [InlineData(ProviderKind.MySql, 1)]
    [InlineData(ProviderKind.PostgreSql, 3)]
    [InlineData(ProviderKind.MySql, 3)]
    public async Task Should_apply_the_sql_cleanup_batch_budget_without_deleting_other_states(ProviderKind kind, int batches)
    {
        // Arrange
        var clock = new ManualTimeProvider();

        await using var harness = await PersistenceHarness.CreateConfiguredAsync(_fixture, kind, services => services.AddSingleton<TimeProvider>(clock));

        var options = harness.Services.GetRequiredService<OutboxOptions>();

        options.MaxDegreeOfParallelism = 1;
        options.CleanupBatchSize = 2;
        options.CleanupBatchesPerCycle = batches;

        var expired = Enumerable.Range(0, 6).Select(_ => TestData.Message()).ToArray();

        foreach (var message in expired)
        {
            message.Status = OutboxStatus.Processed;
            message.ProcessedAtUtc = Now.AddDays(-8);
            message.ExpiresAtUtc = Now.AddDays(-1);
        }

        var protectedStates = Enumerable.Range(0, 4).Select(_ => TestData.Message()).ToArray();

        foreach (var message in protectedStates)
        {
            message.CreatedAtUtc = Now.AddYears(-1);
            message.NextAttemptAtUtc = Now.AddDays(1);
        }
        protectedStates[1].Status = OutboxStatus.Error;
        protectedStates[2].Status = OutboxStatus.Error;
        protectedStates[2].IsTerminal = true;
        protectedStates[2].RetryCount = 100;
        protectedStates[3].LeaseToken = Guid.NewGuid();
        protectedStates[3].LeaseUntilUtc = Now.AddDays(-1);

        var retained = TestData.Message();

        retained.Status = OutboxStatus.Processed;
        retained.ProcessedAtUtc = Now;
        retained.ExpiresAtUtc = Now.AddDays(7);
        await harness.StageAndCommitAsync([.. expired, .. protectedStates, retained]);

        using var worker = new OutboxWorker(harness.Services.GetRequiredService<IServiceScopeFactory>(), options, clock, NullLogger<OutboxWorker>.Instance);

        // Act
        await worker.StartAsync(Token);

        HashSet<TimeSpan> pendingLoops = [options.PollInterval, options.CleanupInterval];

        while (pendingLoops.Count > 0)
            pendingLoops.Remove((await clock.NextTimerAsync(Token)).DueTime);

        await worker.StopAsync(Token);

        var saved = await harness.ReadAsync();

        // Assert
        saved.Count(message => message.Status == OutboxStatus.Processed && message.ExpiresAtUtc <= Now).Should().Be(6 - batches * 2);
        saved.Select(message => message.Id).Should().Contain(protectedStates.Select(message => message.Id)).And.Contain(retained.Id);
        saved.Where(message => message.Status != OutboxStatus.Processed).Should().OnlyContain(message => message.ExpiresAtUtc == null);
    }

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoDriver)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Should_coordinate_renewal_and_confirmation_without_reopening_processed_state(ProviderKind kind)
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, kind);

        var message = TestData.Message();

        await harness.StageAndCommitAsync(message);

        var acquired = (await harness.Persistence.ClaimAsync(Now, TimeSpan.FromMinutes(2), 1, false, Token)).Single();

        var lease = acquired.LeaseToken!.Value;

        await using var renewalScope = harness.NewScope();

        await using var confirmationScope = harness.NewScope();

        var renewal = (IOutboxExecutionPersistence)renewalScope.ServiceProvider.GetRequiredService<IOutboxPersistence>();

        var confirmation = confirmationScope.ServiceProvider.GetRequiredService<IOutboxPersistence>();

        // Act
        var renewing = renewal.RenewAsync(message.Id, lease, Now.AddSeconds(1), TimeSpan.FromMinutes(2), Token).AsTask();

        var confirming = confirmation.CompleteAsync(message.Id, lease, Now.AddSeconds(1), Now.AddDays(7), Token).AsTask();

        await Task.WhenAll(renewing, confirming);

        await using var recoveryScope = harness.NewScope();

        var recovery = recoveryScope.ServiceProvider.GetRequiredService<IOutboxPersistence>();

        var state = await ((IOutboxExecutionPersistence)recovery).ReadExecutionAsync(message.Id, Token);

        if (state!.Status != OutboxStatus.Processed)
            (await recovery.CompleteAsync(message.Id, lease, Now.AddSeconds(2), Now.AddDays(7), Token)).Should().BeTrue();

        var late = await ((IOutboxExecutionPersistence)recovery).RenewAsync(message.Id, lease, Now.AddSeconds(3), TimeSpan.FromMinutes(2), Token);

        // Assert
        (await ((IOutboxExecutionPersistence)recovery).ReadExecutionAsync(message.Id, Token))!.Status.Should().Be(OutboxStatus.Processed);
        late.Should().BeFalse();
        (await harness.ReadAsync()).Single().RetryCount.Should().Be(0);
    }

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoDriver)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Should_apply_conservative_utc_guards_within_the_documented_clock_skew_bound(ProviderKind kind)
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, kind);

        var message = TestData.Message();

        message.NextAttemptAtUtc = Now.AddMinutes(-1);
        await harness.StageAndCommitAsync(message);

        var tolerance = TimeSpan.FromSeconds(2);

        var slowClock = Now - tolerance;

        var acquired = (await harness.Persistence.ClaimAsync(slowClock - tolerance, TimeSpan.FromMinutes(1), 1, false, Token)).Single();

        var oldToken = acquired.LeaseToken!.Value;

        await using var fastScope = harness.NewScope();

        var fast = fastScope.ServiceProvider.GetRequiredService<IOutboxPersistence>();

        // Act
        var fastClock = Now.AddSeconds(55) + tolerance;

        var premature = await fast.ClaimAsync(fastClock - tolerance, TimeSpan.FromMinutes(1), 1, false, Token);

        await using var ownerScope = harness.NewScope();

        var owner = (IOutboxExecutionPersistence)ownerScope.ServiceProvider.GetRequiredService<IOutboxPersistence>();

        var renewed = await owner.RenewAsync(message.Id, oldToken, Now.AddSeconds(55) - tolerance + tolerance, TimeSpan.FromMinutes(1), Token);

        var expiredRenewal = await owner.RenewAsync(message.Id, oldToken, Now.AddSeconds(115), TimeSpan.FromMinutes(1), Token);

        var recovered = await fast.ClaimAsync(Now.AddSeconds(115), TimeSpan.FromMinutes(1), 1, false, Token);

        // Assert
        premature.Should().BeEmpty();
        renewed.Should().BeTrue();
        expiredRenewal.Should().BeFalse();
        recovered.Should().ContainSingle().Which.LeaseToken.Should().NotBe(oldToken);
    }

    [Theory]
    [InlineData(ProviderKind.PostgreSql, false)]
    [InlineData(ProviderKind.MySql, false)]
    [InlineData(ProviderKind.MongoDriver, false)]
    [InlineData(ProviderKind.MongoEntityFramework, false)]
    [InlineData(ProviderKind.PostgreSql, true)]
    [InlineData(ProviderKind.MySql, true)]
    [InlineData(ProviderKind.MongoDriver, true)]
    [InlineData(ProviderKind.MongoEntityFramework, true)]
    public async Task Should_reconcile_confirmation_with_real_persistence_without_reexecuting_transport(ProviderKind kind, bool committed)
    {
        // Arrange
        var clock = new ManualTimeProvider();

        var probe = new ExecutionProbe();

        var transport = Substitute.For<IOutboxTransport>();

        var failed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var failures = 0;

        Task FailOnce(string operation, Guid id, CancellationToken token)
        {
            if (operation == "complete" && Interlocked.Increment(ref failures) == 1)
            {
                failed.SetResult();
                throw new IOException("confirmation response unavailable");
            }

            return Task.CompletedTask;
        }

        if (committed)
            probe.After = FailOnce;
        else
            probe.Before = FailOnce;

        await using var harness = await PersistenceHarness.CreateConfiguredAsync(_fixture, kind, services =>
        {
            services.AddSingleton<TimeProvider>(clock);
            services.AddSingleton(transport);

            var storeType = services.Last(item => item.ServiceType == typeof(IOutboxPersistence)).ImplementationType!;

            services.AddScoped<IOutboxPersistence>(provider => new FaultingExecutionPersistence(
                (IOutboxPersistence)ActivatorUtilities.CreateInstance(provider, storeType), probe));
        });

        var message = TestData.Message();

        await harness.StageAndCommitAsync(message);

        await using var worker = harness.NewScope();

        // Act
        var dispatch = worker.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token).AsTask();

        await failed.Task.WaitAsync(Token);

        var delay = await clock.NextTimerAsync(Token);

        while (delay.DueTime < TimeSpan.FromMilliseconds(125) || delay.DueTime > TimeSpan.FromMilliseconds(250))
            delay = await clock.NextTimerAsync(Token);
        delay.Fire();

        var result = await dispatch;

        var saved = (await harness.ReadAsync()).Single();

        // Assert
        result.Processed.Should().Be(1);
        result.LostLeases.Should().Be(0);
        saved.Status.Should().Be(OutboxStatus.Processed);
        saved.RetryCount.Should().Be(0);
        await transport.Received(1).PublishAsync(
            Arg.Is<OutboxMessage>(published => published.Id == message.Id && published.EventType == message.EventType),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled));
        probe.Calls.Count(call => call == "complete").Should().Be(committed ? 1 : 2);
    }

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoDriver)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Should_fence_expired_replaced_and_reacquired_leases_including_renewal(ProviderKind kind)
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, kind);

        var message = TestData.Message();

        await harness.StageAndCommitAsync(message);

        var first = (await harness.Persistence.ClaimAsync(Now, TimeSpan.FromMinutes(2), 1, false, Token)).Single();

        var oldToken = first.LeaseToken!.Value;

        await using var secondScope = harness.NewScope();

        var secondStore = secondScope.ServiceProvider.GetRequiredService<IOutboxPersistence>();

        // Act
        var expiredRenew = await ((IOutboxExecutionPersistence)secondStore).RenewAsync(message.Id, oldToken, Now.AddMinutes(2), TimeSpan.FromMinutes(2), Token);

        var expiredComplete = await secondStore.CompleteAsync(message.Id, oldToken, Now.AddMinutes(2), Now.AddDays(7), Token);

        var second = (await secondStore.ClaimAsync(Now.AddMinutes(3), TimeSpan.FromMinutes(2), 1, false, Token)).Single();

        var newToken = second.LeaseToken!.Value;

        await using var lateScope = harness.NewScope();

        var late = lateScope.ServiceProvider.GetRequiredService<IOutboxPersistence>();

        var lateRenew = await ((IOutboxExecutionPersistence)late).RenewAsync(message.Id, oldToken, Now.AddMinutes(3), TimeSpan.FromMinutes(2), Token);

        var lateComplete = await late.CompleteAsync(message.Id, oldToken, Now.AddMinutes(3), Now.AddDays(7), Token);

        var lateFailure = await late.FailAsync(message.Id, oldToken, Now.AddMinutes(3), Now.AddMinutes(4), "stale", false, Token);

        var requeue = await late.RequeueAsync(message.Id, Now.AddMinutes(3), Token);

        var renewed = await ((IOutboxExecutionPersistence)secondStore).RenewAsync(message.Id, newToken, Now.AddMinutes(4), TimeSpan.FromMinutes(2), Token);

        var complete = await secondStore.CompleteAsync(message.Id, newToken, Now.AddMinutes(4), Now.AddDays(7), Token);

        var terminalRenew = await ((IOutboxExecutionPersistence)late).RenewAsync(message.Id, newToken, Now.AddMinutes(4), TimeSpan.FromMinutes(2), Token);

        var saved = await ((IOutboxExecutionPersistence)late).ReadExecutionAsync(message.Id, Token);

        // Assert
        newToken.Should().NotBe(oldToken);
        new[] { expiredRenew, expiredComplete, lateRenew, lateComplete, lateFailure, requeue, terminalRenew }.Should().OnlyContain(value => !value);
        renewed.Should().BeTrue();
        complete.Should().BeTrue();
        saved!.Status.Should().Be(OutboxStatus.Processed);
        saved.RetryCount.Should().Be(0);
        saved.Version.Should().Be(4);
    }

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoDriver)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Should_keep_a_long_operation_reserved_and_confirm_it_after_repeated_heartbeats(ProviderKind kind)
    {
        // Arrange
        var clock = new ManualTimeProvider();

        var transport = Substitute.For<IOutboxTransport>();

        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var harness = await PersistenceHarness.CreateConfiguredAsync(_fixture, kind, services =>
        {
            services.AddSingleton<TimeProvider>(clock);
            services.AddSingleton(transport);
        });

        var options = harness.Services.GetRequiredService<OutboxOptions>();

        options.LeaseDuration = TimeSpan.FromSeconds(30);
        options.LeaseRenewalInterval = TimeSpan.FromSeconds(5);
        options.ConfirmationTimeout = TimeSpan.FromSeconds(1);
        options.PublishTimeout = TimeSpan.FromMinutes(3);

        var message = TestData.Message();

        transport.PublishAsync(
            Arg.Is<OutboxMessage>(published => published.Id == message.Id && published.EventType == message.EventType),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(new ValueTask(release.Task));
        await harness.StageAndCommitAsync(message);

        await using var worker = harness.NewScope();

        // Act
        var dispatch = worker.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token).AsTask();

        var heartbeat = await NextHeartbeatAsync(clock, options.LeaseRenewalInterval.Value);

        for (var i = 0; i < 4; i++)
        {
            clock.Now += TimeSpan.FromSeconds(10);
            heartbeat.Fire();
            heartbeat = await NextHeartbeatAsync(clock, options.LeaseRenewalInterval.Value);
        }

        await using var competitor = harness.NewScope();

        var competing = await competitor.ServiceProvider.GetRequiredService<IOutboxPersistence>()
            .ClaimAsync(clock.Now.UtcDateTime, options.LeaseDuration, 1, false, Token);

        release.SetResult();

        var result = await dispatch;

        var saved = (await harness.ReadAsync()).Single();

        // Assert
        competing.Should().BeEmpty();
        result.Processed.Should().Be(1);
        saved.RetryCount.Should().Be(0);
        saved.Status.Should().Be(OutboxStatus.Processed);
        saved.ExpiresAtUtc.Should().Be(saved.ProcessedAtUtc + options.ProcessedRetention);
        await transport.Received(1).PublishAsync(
            Arg.Is<OutboxMessage>(published => published.Id == message.Id && published.EventType == message.EventType),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled));
    }

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoDriver)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Should_preserve_every_nonprocessed_state_during_retention_cleanup(ProviderKind kind)
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, kind);

        var pending = TestData.Message();

        var reserved = TestData.Message();

        reserved.LeaseToken = Guid.NewGuid();
        reserved.LeaseUntilUtc = Now.AddDays(-1);

        var retry = TestData.Message();

        retry.Status = OutboxStatus.Error;
        retry.RetryCount = 3;

        var terminal = TestData.Message();

        terminal.Status = OutboxStatus.Error;
        terminal.IsTerminal = true;
        terminal.RetryCount = 100;

        var retained = TestData.Message();

        var expired = TestData.Message();

        foreach (var message in new[] { pending, reserved, retry, terminal })
            message.CreatedAtUtc = Now.AddYears(-1);
        await harness.StageAndCommitAsync(pending, reserved, retry, terminal, retained, expired);

        await using var ownerScope = harness.NewScope();

        var owner = ownerScope.ServiceProvider.GetRequiredService<IOutboxPersistence>();

        var claimed = await owner.ClaimAsync(Now, TimeSpan.FromMinutes(2), 10, false, Token);

        var retainedClaim = claimed.Single(message => message.Id == retained.Id);

        var expiredClaim = claimed.Single(message => message.Id == expired.Id);

        await owner.CompleteAsync(retained.Id, retainedClaim.LeaseToken!.Value, Now, Now.AddDays(1), Token);
        await owner.CompleteAsync(expired.Id, expiredClaim.LeaseToken!.Value, Now, Now.AddMinutes(1), Token);

        // Act
        var deleted = await owner.DeleteExpiredAsync(Now.AddMinutes(2), 100, Token);

        var states = await harness.ReadAsync();

        // Assert
        deleted.Should().Be(1);
        states.Select(message => message.Id).Should().BeEquivalentTo(new[] { pending.Id, reserved.Id, retry.Id, terminal.Id, retained.Id });
        states.Where(message => message.Status != OutboxStatus.Processed).Should().OnlyContain(message => message.ExpiresAtUtc == null);
    }

    private static async Task<ManualTimer> NextHeartbeatAsync(ManualTimeProvider clock, TimeSpan interval)
    {
        ManualTimer timer;

        do
        {
            timer = await clock.NextTimerAsync(Token);
        }
        while (timer.DueTime != interval);

        return timer;
    }
}
