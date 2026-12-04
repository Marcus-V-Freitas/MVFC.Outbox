using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using MongoDB.Driver;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Messages;
using MVFC.Outbox.MongoDB;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Publishing;
using MVFC.Outbox.Tests.Support;
using Xunit;

namespace MVFC.Outbox.Tests.Integration;

[Collection("Infrastructure")]
public sealed class StorageContractTests(InfrastructureFixture fixture)
{
    private readonly InfrastructureFixture _fixture = fixture;

    private static DateTime Now => FixedTimeProvider.Initial.UtcDateTime;

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoDriver)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Should_preserve_publication_metadata_after_committing_and_reloading(ProviderKind kind)
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, kind);

        var original = TestData.Message();

        original.ProjectId = "another-project";
        original.Attributes = "{\"source\":\"checkout\",\"trace-id\":\"trace-123\"}";
        await harness.StageAndCommitAsync(original);

        // Act
        var stored = (await harness.ReadAsync()).Single();

        var claimed = (await harness.Persistence.ClaimAsync(Now, TimeSpan.FromMinutes(2), 10, false, Token)).Single();

        // Assert
        stored.ProjectId.Should().Be(original.ProjectId);
        stored.Attributes.Should().Be(original.Attributes);
        claimed.ProjectId.Should().Be(original.ProjectId);
        claimed.Attributes.Should().Be(original.Attributes);
    }

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoDriver)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Should_claim_by_priority_then_age_and_defer_retries(ProviderKind kind)
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, kind);

        var old = TestData.Message();

        old.QueuedAtUtc = Now.AddHours(-1);

        var recent = TestData.Message();

        var priority = TestData.Message(10);

        var retry = TestData.Message(100);

        retry.Status = OutboxStatus.Error;

        var deferred = TestData.Message(1000);

        deferred.NextAttemptAtUtc = Now.AddDays(1);

        var terminal = TestData.Message(1000);

        terminal.IsTerminal = true;
        await harness.StageAndCommitAsync(recent, old, priority, retry, deferred, terminal);

        // Act
        var claimed = await harness.Persistence.ClaimAsync(Now, TimeSpan.FromMinutes(2), 10, false, Token);

        // Assert
        claimed.Select(x => x.Id).Should().Equal(priority.Id, old.Id, recent.Id, retry.Id);
        claimed.Should().OnlyContain(x => x.LeaseToken.HasValue && x.LeaseUntilUtc == Now.AddMinutes(2));
    }

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoDriver)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Should_reserve_retry_capacity_when_requested(ProviderKind kind)
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, kind);

        var fresh = TestData.Message(100);

        var retry = TestData.Message();

        retry.Status = OutboxStatus.Error;
        await harness.StageAndCommitAsync(fresh, retry);

        // Act
        var claimed = await harness.Persistence.ClaimAsync(Now, TimeSpan.FromMinutes(2), 1, true, Token);

        // Assert
        claimed.Select(x => x.Id).Should().Equal(retry.Id);
    }

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoDriver)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Should_allow_only_one_active_reservation_between_competing_workers(ProviderKind kind)
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, kind);

        await harness.StageAndCommitAsync(TestData.Message());

        await using var first = harness.NewScope();

        await using var second = harness.NewScope();

        using var start = new Barrier(2);

        // Act
        var claims = await Task.WhenAll(Task.Run(async () =>
        {
            start.SignalAndWait(Token);

            return await first.ServiceProvider.GetRequiredService<IOutboxPersistence>().ClaimAsync(Now, TimeSpan.FromMinutes(2), 1, false, Token);
        }, Token), Task.Run(async () =>
        {
            start.SignalAndWait(Token);

            return await second.ServiceProvider.GetRequiredService<IOutboxPersistence>().ClaimAsync(Now, TimeSpan.FromMinutes(2), 1, false, Token);
        }, Token));

        // Assert
        claims.Sum(x => x.Count).Should().Be(1);
        (await harness.ReadAsync()).Single().LeaseToken.Should().NotBeNull();
    }

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoDriver)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Should_recover_expired_leases_and_reject_stale_acknowledgements(ProviderKind kind)
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, kind);

        var message = TestData.Message();

        await harness.StageAndCommitAsync(message);

        var old = (await harness.Persistence.ClaimAsync(Now, TimeSpan.FromSeconds(1), 1, false, Token)).Single();

        var oldToken = old.LeaseToken!.Value;

        await using var recoveryScope = harness.NewScope();

        var persistence = recoveryScope.ServiceProvider.GetRequiredService<IOutboxPersistence>();

        var recovered = (await persistence.ClaimAsync(Now.AddSeconds(2), TimeSpan.FromMinutes(2), 1, false, Token)).Single();

        // Act
        var staleCompletion = await persistence.CompleteAsync(message.Id, oldToken, Now.AddSeconds(2), Now.AddDays(1), Token);

        var completion = await persistence.CompleteAsync(message.Id, recovered.LeaseToken!.Value, Now.AddSeconds(2), Now.AddDays(1), Token);

        // Assert
        staleCompletion.Should().BeFalse();
        completion.Should().BeTrue();

        var persisted = (await harness.ReadAsync()).Single();

        persisted.Status.Should().Be(OutboxStatus.Processed);
        persisted.LeaseToken.Should().BeNull();
        persisted.ExpiresAtUtc.Should().Be(Now.AddDays(1));
    }

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoDriver)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Should_backoff_errors_and_support_manual_requeue_without_expiring_them(ProviderKind kind)
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, kind);

        var message = TestData.Message();

        await harness.StageAndCommitAsync(message);

        var claimed = (await harness.Persistence.ClaimAsync(Now, TimeSpan.FromMinutes(2), 1, false, Token)).Single();

        // Act
        var failed = await harness.Persistence.FailAsync(message.Id, claimed.LeaseToken!.Value, Now, Now.AddMinutes(5), "BrokerUnavailable", true, Token);

        var ineligible = await harness.Persistence.ClaimAsync(Now.AddMinutes(10), TimeSpan.FromMinutes(2), 1, false, Token);

        var errors = await harness.Persistence.GetErrorsAsync(10, Token);

        var requeued = await harness.Persistence.RequeueAsync(message.Id, Now.AddMinutes(10), Token);

        // Assert
        failed.Should().BeTrue();
        ineligible.Should().BeEmpty();
        errors.Should().ContainSingle().Which.ExpiresAtUtc.Should().BeNull();
        errors.Single().RetryCount.Should().Be(1);
        requeued.Should().BeTrue();

        var persisted = (await harness.ReadAsync()).Single();

        persisted.Status.Should().Be(OutboxStatus.Pending);
        persisted.RetryCount.Should().Be(0);
        persisted.IsTerminal.Should().BeFalse();
        persisted.Error.Should().BeNull();
        (await harness.Persistence.RequeueAsync(Guid.NewGuid(), Now, Token)).Should().BeFalse();
        (await harness.Persistence.FailAsync(message.Id, Guid.NewGuid(), Now, Now, "stale", false, Token)).Should().BeFalse();
    }

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoDriver)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Should_delete_only_expired_processed_messages_in_bounded_batches(ProviderKind kind)
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, kind);

        var expired = TestData.Message();

        expired.Status = OutboxStatus.Processed;
        expired.ExpiresAtUtc = Now.AddMinutes(1);

        var retained = TestData.Message();

        retained.Status = OutboxStatus.Processed;
        retained.ExpiresAtUtc = Now.AddDays(1);

        var pending = TestData.Message();

        await harness.StageAndCommitAsync(expired, retained, pending);

        // Act
        var deleted = await harness.Persistence.DeleteExpiredAsync(Now.AddMinutes(2), 1, Token);

        // Assert
        deleted.Should().Be(1);
        (await harness.ReadAsync()).Select(x => x.Id).Should().BeEquivalentTo([retained.Id, pending.Id]);
    }

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Should_commit_or_rollback_business_state_and_the_outbox_together(ProviderKind kind)
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, kind);

        var publisher = harness.Services.GetRequiredService<IOutboxPublisher>();

        var committed = new BusinessRecord { Id = "committed", Name = "saved" };

        var rolledBack = new BusinessRecord { Id = "rolled-back", Name = "discarded" };

        // Act
        await using (var transaction = await harness.Context.Database.BeginTransactionAsync(Token))
        {
            harness.Context.Orders.Add(committed);

            var receipt = await publisher.For(committed).To(TestData.TopicId).EnqueueAsync(Token);

            receipt.WriteState.Should().Be(OutboxWriteState.Staged);
            await harness.Context.SaveChangesAsync(Token);
            await transaction.CommitAsync(Token);
        }
        harness.Context.ChangeTracker.Clear();
        await using (var transaction = await harness.Context.Database.BeginTransactionAsync(Token))
        {
            harness.Context.Orders.Add(rolledBack);
            await publisher.For(rolledBack).To(TestData.TopicId).EnqueueAsync(Token);
            await harness.Context.SaveChangesAsync(Token);
            await transaction.RollbackAsync(Token);
        }
        harness.Context.ChangeTracker.Clear();

        // Assert
        (await harness.Context.Orders.ToListAsync(Token)).Select(x => x.Id).Should().Equal("committed");
        (await harness.ReadAsync()).Select(x => x.AggregateId).Should().Equal("committed");
    }

    [Fact]
    public async Task Should_enlist_native_mongo_writes_in_the_callers_transaction()
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, ProviderKind.MongoDriver);

        var client = harness.Services.GetRequiredService<IMongoClient>();

        using var session = await client.StartSessionAsync(cancellationToken: Token);

        var orders = harness.MongoDatabase.GetCollection<BusinessRecord>("orders");

        session.StartTransaction();
        harness.Services.GetRequiredService<MongoOutboxSession>().Enlist(session);

        // Act
        await orders.InsertOneAsync(session, new BusinessRecord()
        {
            Id = "rollback",
            Name = "discarded"
        }, cancellationToken: Token);

        var receipt = await harness.Services.GetRequiredService<IOutboxPublisher>()
            .For(new BusinessRecord { Id = "rollback" }).To(TestData.TopicId).EnqueueAsync(Token);

        await session.AbortTransactionAsync(Token);

        // Assert
        receipt.WriteState.Should().Be(OutboxWriteState.Staged);
        (await harness.ReadAsync()).Should().BeEmpty();
        (await orders.CountDocumentsAsync(FilterDefinition<BusinessRecord>.Empty, cancellationToken: Token)).Should().Be(0);

        var stale = async () => await harness.StageAndCommitAsync(TestData.Message());

        await stale.Should().ThrowAsync<InvalidOperationException>();
    }
}
