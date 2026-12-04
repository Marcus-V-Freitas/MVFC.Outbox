using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Tests.Support;
using MVFC.Outbox.Transport;
using NSubstitute;
using Xunit;

namespace MVFC.Outbox.Tests.Integration;

[Collection("Infrastructure")]
public sealed class DispatchReliabilityTests(InfrastructureFixture fixture)
{
    private readonly InfrastructureFixture _fixture = fixture;

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private static DateTime Now => FixedTimeProvider.Initial.UtcDateTime;

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoDriver)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Should_confirm_independent_messages_before_a_slow_operation_finishes(ProviderKind kind)
    {
        // Arrange
        var fast = TestData.Message();

        var slow = TestData.Message();

        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var confirmed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var transport = Substitute.For<IOutboxTransport>();

        transport.PublishAsync(
            Arg.Is<OutboxMessage>(message => message.Id == slow.Id),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(new ValueTask(release.Task));

        var probe = new ExecutionProbe();

        probe.After = (operation, id, _) =>
        {
            if (operation == "complete" && id == fast.Id)
                confirmed.TrySetResult();

            return Task.CompletedTask;
        };

        await using var harness = await PersistenceHarness.CreateConfiguredAsync(_fixture, kind,
            services => ConfigureDispatch(services, transport, probe));

        await harness.StageAndCommitAsync(fast, slow);

        var dispatcher = harness.Services.GetRequiredService<OutboxDispatcher>();

        // Act
        var dispatch = dispatcher.DispatchAsync(cancellationToken: Token).AsTask();

        await confirmed.Task.WaitAsync(Token);

        var statesBeforeRelease = await harness.ReadAsync();

        release.SetResult();

        var result = await dispatch;

        // Assert
        statesBeforeRelease.Single(message => message.Id == fast.Id).Status.Should().Be(OutboxStatus.Processed);
        statesBeforeRelease.Single(message => message.Id == slow.Id).Status.Should().Be(OutboxStatus.Pending);
        result.Processed.Should().Be(2);
    }

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoDriver)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Should_recover_only_the_unconfirmed_message_after_a_successful_external_operation(ProviderKind kind)
    {
        // Arrange
        var unconfirmed = TestData.Message();

        var confirmed = TestData.Message();

        var transport = Substitute.For<IOutboxTransport>();

        var probe = new ExecutionProbe();

        probe.Before = (operation, id, _) => operation == "complete" && id == unconfirmed.Id
            ? Task.FromException(new IOException("confirmation unavailable"))
            : Task.CompletedTask;

        await using var harness = await PersistenceHarness.CreateConfiguredAsync(_fixture, kind, services =>
        {
            ConfigureDispatch(services, transport, probe);
        });

        var options = harness.Services.GetRequiredService<MVFC.Outbox.Configuration.OutboxOptions>();

        options.ConfirmationRetryAttempts = 2;
        options.InitialRetryDelay = TimeSpan.FromMilliseconds(1);
        await harness.StageAndCommitAsync(unconfirmed, confirmed);

        // Act
        var result = await harness.Services.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token);

        await using var recovery = harness.NewScope();

        var messages = await recovery.ServiceProvider.GetRequiredService<IOutboxPersistence>()
            .ClaimAsync(Now.AddMinutes(3), TimeSpan.FromMinutes(2), 10, false, Token);

        // Assert
        result.Should().Be(new OutboxDispatchResult(2, 1, 0, 1));
        probe.Calls.Count(operation => operation == "complete").Should().Be(3);
        messages.Should().ContainSingle().Which.Id.Should().Be(unconfirmed.Id);
        await transport.Received(1).PublishAsync(Arg.Is<OutboxMessage>(published => published.Id == unconfirmed.Id),
            "orders-created", Arg.Is<CancellationToken>(token => token.CanBeCanceled));
        await transport.Received(1).PublishAsync(Arg.Is<OutboxMessage>(published => published.Id == confirmed.Id),
            "orders-created", Arg.Is<CancellationToken>(token => token.CanBeCanceled));
        (await harness.ReadAsync()).Single(message => message.Id == confirmed.Id).Status.Should().Be(OutboxStatus.Processed);
    }

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoDriver)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Should_leave_interrupted_work_recoverable_after_shutdown(ProviderKind kind)
    {
        // Arrange
        using var stopping = CancellationTokenSource.CreateLinkedTokenSource(Token);

        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var transport = Substitute.For<IOutboxTransport>();

        var message = TestData.Message();

        transport.PublishAsync(
            Arg.Is<OutboxMessage>(published => published.Id == message.Id && published.EventType == message.EventType),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(call =>
            {
                started.TrySetResult();

                return new ValueTask(Task.Delay(Timeout.InfiniteTimeSpan, call.ArgAt<CancellationToken>(2)));
            });

        await using var harness = await PersistenceHarness.CreateConfiguredAsync(_fixture, kind,
            services => services.AddSingleton(transport));

        await harness.StageAndCommitAsync(message);

        // Act
        var dispatch = harness.Services.GetRequiredService<OutboxDispatcher>()
            .DispatchAsync(cancellationToken: stopping.Token).AsTask();

        await started.Task.WaitAsync(Token);
        stopping.Cancel();

        var interrupted = async () => await dispatch;

        await interrupted.Should().ThrowAsync<OperationCanceledException>();

        await using var recovery = harness.NewScope();

        var recovered = await recovery.ServiceProvider.GetRequiredService<IOutboxPersistence>()
            .ClaimAsync(Now.AddMinutes(3), TimeSpan.FromMinutes(2), 1, false, Token);

        // Assert
        recovered.Should().ContainSingle().Which.Id.Should().Be(message.Id);
        recovered.Single().RetryCount.Should().Be(0);
    }

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoDriver)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Should_measure_only_currently_eligible_unleased_work(ProviderKind kind)
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, kind);

        var eligible = TestData.Message();

        eligible.CreatedAtUtc = Now.AddHours(-1);

        var deferred = TestData.Message();

        deferred.NextAttemptAtUtc = Now.AddHours(1);

        var leased = TestData.Message();

        leased.LeaseToken = Guid.NewGuid();
        leased.LeaseUntilUtc = Now.AddHours(1);

        var terminal = TestData.Message();

        terminal.IsTerminal = true;

        var processed = TestData.Message();

        processed.Status = OutboxStatus.Processed;
        await harness.StageAndCommitAsync(eligible, deferred, leased, terminal, processed);

        // Act
        var snapshot = await ((IOutboxBacklogReader)harness.Persistence).ReadBacklogAsync(Now, Token);

        // Assert
        snapshot.Should().Be(new OutboxBacklogSnapshot(1, eligible.CreatedAtUtc));
    }

    private static void ConfigureDispatch(IServiceCollection services, IOutboxTransport transport, ExecutionProbe probe)
    {
        var registration = services.Last(service => service.ServiceType == typeof(IOutboxPersistence));

        services.AddSingleton(transport);
        services.AddScoped<IOutboxPersistence>(provider => new FaultingExecutionPersistence(
            (IOutboxPersistence)ActivatorUtilities.CreateInstance(provider, registration.ImplementationType!), probe));
    }
}
