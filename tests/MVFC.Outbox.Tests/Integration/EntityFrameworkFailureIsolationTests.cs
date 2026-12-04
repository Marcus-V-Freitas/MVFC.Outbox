using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Tests.Support;
using Xunit;

namespace MVFC.Outbox.Tests.Integration;

[Collection("Infrastructure")]
public sealed class EntityFrameworkFailureIsolationTests(InfrastructureFixture fixture)
{
    private readonly InfrastructureFixture _fixture = fixture;

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private static DateTime Now => FixedTimeProvider.Initial.UtcDateTime;

    private Task<PersistenceHarness> CreateTrackedPersistenceAsync(ProviderKind kind, params IInterceptor[] interceptors) =>
        PersistenceHarness.CreateConfiguredAsync(_fixture, kind, services =>
            services.AddScoped<IOutboxPersistence, EntityFrameworkOutboxPersistence<TestApplicationDbContext>>(), interceptors);

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Tracked_adapter_should_reject_requeue_of_a_missing_message(ProviderKind kind)
    {
        // Arrange
        await using var harness = await CreateTrackedPersistenceAsync(kind);

        // Act
        var requeued = await harness.Persistence.RequeueAsync(Guid.NewGuid(), Now, Token);

        // Assert
        requeued.Should().BeFalse();
    }

    public static IEnumerable<object[]> FailureCases()
    {
        foreach (var provider in new[] { ProviderKind.PostgreSql, ProviderKind.MySql, ProviderKind.MongoEntityFramework })
            foreach (var operation in new[] { "Claim", "Complete", "Fail", "Requeue" })
                foreach (var failure in new[] { "Infrastructure", "Cancellation", "Concurrency" })
                    yield return [provider, operation, failure];
    }

    public static IEnumerable<object[]> SuccessCases()
    {
        foreach (var provider in new[] { ProviderKind.PostgreSql, ProviderKind.MySql, ProviderKind.MongoEntityFramework })
            foreach (var operation in new[] { "Claim", "Complete", "Fail", "Requeue" })
                yield return [provider, operation];
    }

    [Theory]
    [MemberData(nameof(FailureCases))]
    public async Task Should_isolate_a_failed_versioned_save_and_preserve_other_tracked_entities(
        ProviderKind kind, string operation, string failureKind)
    {
        // Arrange
        var interceptor = new OneShotSaveFailureInterceptor();

        await using var harness = await CreateTrackedPersistenceAsync(kind, interceptor);

        var first = PrepareMessage(operation);

        var second = PrepareMessage("Complete");

        await harness.StageAndCommitAsync(first, second);

        await using var originalScope = harness.NewScope();

        var original = await originalScope.ServiceProvider.GetRequiredService<TestApplicationDbContext>()
            .Set<OutboxMessage>().AsNoTracking().SingleAsync(message => message.Id == first.Id, Token);

        var other = new BusinessRecord() { Id = "legitimate-write", Name = "preserved" };

        harness.Context.Orders.Add(other);

        using var canceled = new CancellationTokenSource();

        canceled.Cancel();

        Exception failure = failureKind switch
        {
            "Cancellation" => new OperationCanceledException(canceled.Token),
            "Concurrency" => new DbUpdateConcurrencyException("injected conflict"),
            _ => new DbUpdateException("injected save failure"),
        };

        interceptor.TargetId = first.Id;
        interceptor.Failure = failure;

        // Act
        var act = async () => await ExecuteAsync(harness.Persistence, operation, first);

        if (failureKind == "Concurrency")
        {
            (await ExecuteAsync(harness.Persistence, operation, first)).Should().BeFalse();
        }
        else
        {
            var thrown = await act.Should().ThrowAsync<Exception>();

            thrown.Which.Should().BeSameAs(failure);

            if (failureKind == "Cancellation")
                ((OperationCanceledException)thrown.Which).CancellationToken.Should().Be(canceled.Token);
        }

        var failedState = harness.Context.Entry(first).State;

        var otherState = harness.Context.Entry(other).State;

        var completed = await harness.Persistence.CompleteAsync(second.Id, second.LeaseToken!.Value, Now, Now.AddDays(7), Token);

        await using var verification = harness.NewScope();

        var context = verification.ServiceProvider.GetRequiredService<TestApplicationDbContext>();

        var saved = await context.Set<OutboxMessage>().AsNoTracking().SingleAsync(message => message.Id == first.Id, Token);

        // Assert
        interceptor.Failure.Should().BeNull();
        failedState.Should().Be(EntityState.Detached);
        otherState.Should().Be(EntityState.Added);
        completed.Should().BeTrue();
        saved.Should().BeEquivalentTo(original);
        (await context.Orders.AsNoTracking().SingleAsync(Token)).Should().BeEquivalentTo(other);

        var confirmed = await context.Set<OutboxMessage>().AsNoTracking().SingleAsync(message => message.Id == second.Id, Token);

        confirmed.Status.Should().Be(OutboxStatus.Processed);
        confirmed.Version.Should().Be(1);
    }

    [Theory]
    [MemberData(nameof(SuccessCases))]
    public async Task Should_increment_version_once_per_successful_transition(ProviderKind kind, string operation)
    {
        // Arrange
        await using var harness = await CreateTrackedPersistenceAsync(kind);

        var message = PrepareMessage(operation);

        await harness.StageAndCommitAsync(message);

        // Act
        var result = await ExecuteAsync(harness.Persistence, operation, message);

        await using var verification = harness.NewScope();

        var saved = await verification.ServiceProvider.GetRequiredService<TestApplicationDbContext>()
            .Set<OutboxMessage>().AsNoTracking().SingleAsync(Token);

        // Assert
        result.Should().BeTrue();
        saved.Version.Should().Be(1);
        saved.Status.Should().Be(operation switch
        {
            "Complete" => OutboxStatus.Processed,
            "Fail" => OutboxStatus.Error,
            _ => OutboxStatus.Pending,
        });
    }

    [Theory]
    [InlineData(ProviderKind.PostgreSql, false)]
    [InlineData(ProviderKind.MySql, false)]
    [InlineData(ProviderKind.MongoEntityFramework, false)]
    [InlineData(ProviderKind.PostgreSql, true)]
    [InlineData(ProviderKind.MySql, true)]
    [InlineData(ProviderKind.MongoEntityFramework, true)]
    public async Task Should_preserve_prior_claims_and_handle_a_failed_candidate(ProviderKind kind, bool concurrency)
    {
        // Arrange
        var interceptor = new OneShotSaveFailureInterceptor();

        await using var harness = await CreateTrackedPersistenceAsync(kind, interceptor);

        var first = TestData.Message(30);

        var failed = TestData.Message(20);

        var last = TestData.Message(10);

        await harness.StageAndCommitAsync(first, failed, last);

        Exception failure = concurrency ? new DbUpdateConcurrencyException("conflict") : new DbUpdateException("save failure");

        interceptor.TargetId = failed.Id;
        interceptor.Failure = failure;

        // Act
        var claim = async () => await harness.Persistence.ClaimAsync(Now, TimeSpan.FromMinutes(2), 3, false, Token);

        if (concurrency)
        {
            var claimed = await claim();

            claimed.Select(message => message.Id).Should().Equal(first.Id, last.Id);
        }
        else
        {
            (await claim.Should().ThrowAsync<DbUpdateException>()).Which.Should().BeSameAs(failure);
        }

        await harness.Context.SaveChangesAsync(Token);

        await using var verification = harness.NewScope();

        var persisted = await verification.ServiceProvider.GetRequiredService<TestApplicationDbContext>()
            .Set<OutboxMessage>().AsNoTracking().ToListAsync(Token);

        var recovered = await verification.ServiceProvider.GetRequiredService<IOutboxPersistence>()
            .ClaimAsync(Now.AddMinutes(3), TimeSpan.FromMinutes(2), 3, false, Token);

        // Assert
        harness.Context.Entry(failed).State.Should().Be(EntityState.Detached);
        persisted.Single(message => message.Id == first.Id).Version.Should().Be(1);
        persisted.Single(message => message.Id == first.Id).LeaseToken.Should().Be(first.LeaseToken);
        persisted.Single(message => message.Id == failed.Id).Version.Should().Be(0);
        persisted.Single(message => message.Id == failed.Id).LeaseToken.Should().BeNull();
        persisted.Single(message => message.Id == last.Id).Version.Should().Be(concurrency ? 1 : 0);
        recovered.Select(message => message.Id).Should().BeEquivalentTo(new[] { first.Id, failed.Id, last.Id });
        recovered.Single(message => message.Id == first.Id).LeaseToken.Should().NotBe(first.LeaseToken!.Value);
    }

    private static OutboxMessage PrepareMessage(string operation)
    {
        var message = TestData.Message();

        if (operation is "Complete" or "Fail")
        {
            message.LeaseToken = Guid.NewGuid();
            message.LeaseUntilUtc = Now.AddMinutes(2);
        }

        if (operation == "Requeue")
        {
            message.Status = OutboxStatus.Error;
            message.RetryCount = 3;
            message.IsTerminal = true;
            message.Error = "previous failure";
        }

        return message;
    }

    private static async Task<bool> ExecuteAsync(IOutboxPersistence persistence, string operation, OutboxMessage message) => operation switch
    {
        "Claim" => (await persistence.ClaimAsync(Now, TimeSpan.FromMinutes(2), 1, false, Token)).Count == 1,
        "Complete" => await persistence.CompleteAsync(message.Id, message.LeaseToken!.Value, Now, Now.AddDays(7), Token),
        "Fail" => await persistence.FailAsync(message.Id, message.LeaseToken!.Value, Now, Now.AddSeconds(5), "failure", false, Token),
        "Requeue" => await persistence.RequeueAsync(message.Id, Now, Token),
        _ => throw new ArgumentOutOfRangeException(nameof(operation)),
    };

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task CompleteAsync_WhenSaveFails_ShouldNotPersistFailedMessageOnNextConfirmation(ProviderKind kind)
    {
        // Arrange
        var interceptor = new OneShotSaveFailureInterceptor();

        await using var harness = await CreateTrackedPersistenceAsync(kind, interceptor);

        var first = TestData.Message();

        var second = TestData.Message();

        await harness.StageAndCommitAsync(first, second);
        await harness.Persistence.ClaimAsync(Now, TimeSpan.FromMinutes(2), 2, false, Token);

        var originalLease = first.LeaseToken!.Value;

        var originalVersion = first.Version;

        var failure = new DbUpdateException("injected save failure");

        interceptor.TargetId = first.Id;
        interceptor.Failure = failure;

        // Act
        var act = async () => await harness.Persistence.CompleteAsync(first.Id, originalLease, Now, Now.AddDays(7), Token);

        var thrown = await act.Should().ThrowAsync<DbUpdateException>();

        await harness.Persistence.CompleteAsync(second.Id, second.LeaseToken!.Value, Now, Now.AddDays(7), Token);

        await using var verification = harness.NewScope();

        var context = verification.ServiceProvider.GetRequiredService<TestApplicationDbContext>();

        var saved = await context.Set<OutboxMessage>().AsNoTracking().ToListAsync(Token);

        // Assert
        thrown.Which.Should().BeSameAs(failure);

        var unchanged = saved.Single(message => message.Id == first.Id);

        unchanged.Status.Should().Be(OutboxStatus.Pending);
        unchanged.Version.Should().Be(originalVersion);
        unchanged.LeaseToken.Should().Be(originalLease);
        unchanged.LeaseUntilUtc.Should().Be(Now.AddMinutes(2));
        harness.Context.Entry(first).State.Should().Be(EntityState.Detached);
        saved.Single(message => message.Id == second.Id).Status.Should().Be(OutboxStatus.Processed);
        saved.Single(message => message.Id == second.Id).Version.Should().Be(originalVersion + 1);

        var recovered = await verification.ServiceProvider.GetRequiredService<IOutboxPersistence>()
            .ClaimAsync(Now.AddMinutes(3), TimeSpan.FromMinutes(2), 2, false, Token);

        recovered.Should().ContainSingle().Which.Id.Should().Be(first.Id);
        recovered.Single().LeaseToken.Should().NotBe(originalLease);
    }
}
