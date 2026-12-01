using FluentAssertions;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Tests.Support;
using MVFC.Outbox.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Xunit;

namespace MVFC.Outbox.Tests.Integration;

[Collection("Infrastructure")]
public sealed class DispatchReliabilityTests(InfrastructureFixture fixture)
{
    private static CancellationToken Token => TestContext.Current.CancellationToken;
    private static DateTime Now => FixedTimeProvider.Initial.UtcDateTime;

    [Theory]
    [InlineData(StoreKind.PostgreSql)]
    [InlineData(StoreKind.MySql)]
    [InlineData(StoreKind.MongoDriver)]
    [InlineData(StoreKind.MongoEntityFramework)]
    public async Task Should_confirm_independent_messages_before_a_slow_operation_finishes(StoreKind kind)
    {
        // Arrange
        await using var harness = await StoreHarness.CreateAsync(fixture, kind);
        var fast = TestData.Message();
        var slow = TestData.Message();
        await harness.StageAndCommitAsync(fast, slow);
        TaskCompletionSource release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource confirmed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var transport = Substitute.For<IOutboxTransport>();
        transport.PublishAsync(Arg.Is<OutboxMessage>(message => message.Id == slow.Id), Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(new ValueTask(release.Task));
        var store = ForwardClaims(harness.Store);
        async Task<bool> CompleteAsync(Guid id, Guid lease, DateTime now, DateTime expires, CancellationToken token)
        {
            var saved = await harness.Store.CompleteAsync(id, lease, now, expires, token);

            if (id == fast.Id)
                confirmed.TrySetResult();

            return saved;
        }
        store.CompleteAsync(Arg.Any<Guid>(), Arg.Any<Guid>(), Arg.Any<DateTime>(), Arg.Any<DateTime>(), Arg.Any<CancellationToken>())
            .Returns(call => new ValueTask<bool>(CompleteAsync(call.ArgAt<Guid>(0), call.ArgAt<Guid>(1),
                call.ArgAt<DateTime>(2), call.ArgAt<DateTime>(3), call.ArgAt<CancellationToken>(4))));
        var dispatcher = Create(store, transport);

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
    [InlineData(StoreKind.PostgreSql)]
    [InlineData(StoreKind.MySql)]
    [InlineData(StoreKind.MongoDriver)]
    [InlineData(StoreKind.MongoEntityFramework)]
    public async Task Should_recover_only_the_unconfirmed_message_after_a_successful_external_operation(StoreKind kind)
    {
        // Arrange
        await using var harness = await StoreHarness.CreateAsync(fixture, kind);
        var unconfirmed = TestData.Message();
        var confirmed = TestData.Message();
        await harness.StageAndCommitAsync(unconfirmed, confirmed);
        var transport = Substitute.For<IOutboxTransport>();
        var store = ForwardClaims(harness.Store);
        store.CompleteAsync(Arg.Any<Guid>(), Arg.Any<Guid>(), Arg.Any<DateTime>(), Arg.Any<DateTime>(), Arg.Any<CancellationToken>())
            .Returns(call => call.ArgAt<Guid>(0) == unconfirmed.Id
                ? ValueTask.FromException<bool>(new IOException("confirmation unavailable"))
                : harness.Store.CompleteAsync(call.ArgAt<Guid>(0), call.ArgAt<Guid>(1), call.ArgAt<DateTime>(2),
                    call.ArgAt<DateTime>(3), call.ArgAt<CancellationToken>(4)));

        // Act
        var act = async () => await Create(store, transport).DispatchAsync(cancellationToken: Token);
        await act.Should().ThrowAsync<IOException>();
        await using var recovery = harness.NewScope();
        var messages = await recovery.ServiceProvider.GetRequiredService<IOutboxStore>()
            .ClaimAsync(Now.AddMinutes(3), TimeSpan.FromMinutes(2), 10, false, Token);

        // Assert
        messages.Should().ContainSingle().Which.Id.Should().Be(unconfirmed.Id);
        await transport.Received(2).PublishAsync(Arg.Any<OutboxMessage>(), Arg.Any<string>(), Arg.Any<CancellationToken>());
        (await harness.ReadAsync()).Single(message => message.Id == confirmed.Id).Status.Should().Be(OutboxStatus.Processed);
    }

    [Theory]
    [InlineData(StoreKind.PostgreSql)]
    [InlineData(StoreKind.MySql)]
    [InlineData(StoreKind.MongoDriver)]
    [InlineData(StoreKind.MongoEntityFramework)]
    public async Task Should_leave_interrupted_work_recoverable_after_shutdown(StoreKind kind)
    {
        // Arrange
        await using var harness = await StoreHarness.CreateAsync(fixture, kind);
        var message = TestData.Message();
        await harness.StageAndCommitAsync(message);
        using var stopping = CancellationTokenSource.CreateLinkedTokenSource(Token);
        TaskCompletionSource started = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var transport = Substitute.For<IOutboxTransport>();
        transport.PublishAsync(Arg.Any<OutboxMessage>(), Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(call =>
            {
                started.TrySetResult();
                return new ValueTask(Task.Delay(Timeout.InfiniteTimeSpan, call.ArgAt<CancellationToken>(2)));
            });

        // Act
        var dispatch = Create(harness.Store, transport).DispatchAsync(cancellationToken: stopping.Token).AsTask();
        await started.Task.WaitAsync(Token);
        stopping.Cancel();
        var interrupted = async () => await dispatch;
        await interrupted.Should().ThrowAsync<OperationCanceledException>();
        await using var recovery = harness.NewScope();
        var recovered = await recovery.ServiceProvider.GetRequiredService<IOutboxStore>()
            .ClaimAsync(Now.AddMinutes(3), TimeSpan.FromMinutes(2), 1, false, Token);

        // Assert
        recovered.Should().ContainSingle().Which.Id.Should().Be(message.Id);
        recovered.Single().Attempts.Should().Be(0);
    }

    [Theory]
    [InlineData(StoreKind.PostgreSql)]
    [InlineData(StoreKind.MySql)]
    [InlineData(StoreKind.MongoDriver)]
    [InlineData(StoreKind.MongoEntityFramework)]
    public async Task Should_measure_only_currently_eligible_unleased_work(StoreKind kind)
    {
        // Arrange
        await using var harness = await StoreHarness.CreateAsync(fixture, kind);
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
        var snapshot = await ((IOutboxBacklogReader)harness.Store).ReadBacklogAsync(Now, Token);

        // Assert
        snapshot.Should().Be(new OutboxBacklogSnapshot(1, eligible.CreatedAtUtc));
    }

    private static IOutboxStore ForwardClaims(IOutboxStore actual)
    {
        var store = Substitute.For<IOutboxStore>();
        store.ClaimAsync(Arg.Any<DateTime>(), Arg.Any<TimeSpan>(), Arg.Any<int>(), Arg.Any<bool>(), Arg.Any<CancellationToken>())
            .Returns(call => actual.ClaimAsync(call.ArgAt<DateTime>(0), call.ArgAt<TimeSpan>(1), call.ArgAt<int>(2),
                call.ArgAt<bool>(3), call.ArgAt<CancellationToken>(4)));
        return store;
    }

    private static OutboxDispatcher Create(IOutboxStore store, IOutboxTransport transport)
    {
        var options = TestData.Options();
        options.MaxDegreeOfParallelism = 2;
        return new(store, transport, options, new FixedTimeProvider(), new(options, new Random(123)),
            NullLogger<OutboxDispatcher>.Instance);
    }
}
