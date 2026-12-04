using System.Runtime.CompilerServices;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Tests.Support;
using Xunit;

namespace MVFC.Outbox.Tests.Integration;

[Collection("Infrastructure")]
public sealed class AtomicPersistenceTests(InfrastructureFixture fixture)
{
    private readonly InfrastructureFixture _fixture = fixture;

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private static DateTime Now => FixedTimeProvider.Initial.UtcDateTime;

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Worker_transitions_should_not_commit_pending_application_changes(ProviderKind kind)
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, kind);

        var message = TestData.Message();

        await harness.StageAndCommitAsync(message);

        var pending = new BusinessRecord() { Id = "not-committed", Name = "pending" };

        harness.Context.Orders.Add(pending);

        // Act
        var claimed = (await harness.Persistence.ClaimAsync(Now, TimeSpan.FromMinutes(2), 1, false, Token)).Single();

        var execution = (IOutboxExecutionPersistence)harness.Persistence;

        var renewed = await execution.RenewAsync(claimed.Id, claimed.LeaseToken!.Value, Now.AddSeconds(1), TimeSpan.FromMinutes(2), Token);

        var completed = await harness.Persistence.CompleteAsync(claimed.Id, claimed.LeaseToken.Value, Now.AddSeconds(2), Now.AddDays(7), Token);

        await using var verification = harness.NewScope();

        var context = verification.ServiceProvider.GetRequiredService<TestApplicationDbContext>();

        var stored = await context.Set<OutboxMessage>().AsNoTracking().SingleAsync(Token);

        // Assert
        renewed.Should().BeTrue();
        completed.Should().BeTrue();
        stored.Status.Should().Be(OutboxStatus.Processed);
        stored.Version.Should().Be(3);
        (await context.Orders.CountAsync(Token)).Should().Be(0);
        harness.Context.Entry(pending).State.Should().Be(EntityState.Added);
    }

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    public async Task Claim_should_skip_a_row_locked_by_another_transaction(ProviderKind kind)
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, kind);

        var priority = TestData.Message(100);

        var available = TestData.Message();

        await harness.StageAndCommitAsync(priority, available);

        await using var owner = harness.NewScope();

        var context = owner.ServiceProvider.GetRequiredService<TestApplicationDbContext>();

        await using var transaction = await context.Database.BeginTransactionAsync(Token);

        var sql = new RelationalOutboxSql(context);

        var statement = $"SELECT * FROM {sql.Table} WHERE {sql.Column(nameof(OutboxMessage.Id))} = {{0}} FOR UPDATE";

        await context.Database.ExecuteSqlAsync(FormattableStringFactory.Create(statement, priority.Id), Token);

        // Act
        await using var competitor = harness.NewScope();

        var claimed = await competitor.ServiceProvider.GetRequiredService<IOutboxPersistence>()
            .ClaimAsync(Now, TimeSpan.FromMinutes(2), 2, false, Token);

        await transaction.RollbackAsync(Token);

        var remaining = await harness.Persistence.ClaimAsync(Now, TimeSpan.FromMinutes(2), 2, false, Token);

        // Assert
        claimed.Should().ContainSingle().Which.Id.Should().Be(available.Id);
        remaining.Should().ContainSingle().Which.Id.Should().Be(priority.Id);
        claimed.Single().LeaseToken.Should().NotBe(remaining.Single().LeaseToken!.Value);
    }
}
