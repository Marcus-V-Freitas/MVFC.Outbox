using MVFC.Outbox.Messages;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Tests.Support;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class EntityFrameworkConcurrencyTests
{
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Should_discard_a_claim_lost_between_reading_and_saving()
    {
        // Arrange
        var database = Guid.NewGuid().ToString();
        var shared = new Microsoft.EntityFrameworkCore.Storage.InMemoryDatabaseRoot();
        var options = new DbContextOptionsBuilder<OutboxDbContext>().UseInMemoryDatabase(database, shared).Options;
        await using OutboxDbContext competitor = new(options);
        var message = TestData.Message();
        competitor.Messages.Add(message);
        await competitor.SaveChangesAsync(Token);
        competitor.ChangeTracker.Clear();
        var winningStore = new EntityFrameworkOutboxStore<OutboxDbContext>(competitor);
        BeforeSaveInterceptor interceptor = new(async () =>
        {
            var won = await winningStore.ClaimAsync(FixedTimeProvider.Initial.UtcDateTime, TimeSpan.FromMinutes(2), 1, false, Token);
            won.Should().ContainSingle();
        });
        var losingOptions = new DbContextOptionsBuilder<OutboxDbContext>().UseInMemoryDatabase(database, shared).AddInterceptors(interceptor).Options;
        await using OutboxDbContext loser = new(losingOptions);
        var losingStore = new EntityFrameworkOutboxStore<OutboxDbContext>(loser);

        // Act
        var claimed = await losingStore.ClaimAsync(FixedTimeProvider.Initial.UtcDateTime, TimeSpan.FromMinutes(2), 1, false, Token);

        // Assert
        claimed.Should().BeEmpty();
        loser.ChangeTracker.Entries<OutboxMessage>().Should().BeEmpty();
        (await competitor.Messages.AsNoTracking().SingleAsync(Token)).LeaseToken.Should().NotBeNull();
    }

    [Fact]
    public async Task Should_reject_a_stale_completion_when_the_version_changes_after_claiming()
    {
        // Arrange
        var options = new DbContextOptionsBuilder<OutboxDbContext>().UseInMemoryDatabase(Guid.NewGuid().ToString()).Options;
        await using OutboxDbContext owner = new(options);
        var message = TestData.Message();
        owner.Messages.Add(message);
        await owner.SaveChangesAsync(Token);
        var store = new EntityFrameworkOutboxStore<OutboxDbContext>(owner);
        var claimed = (await store.ClaimAsync(FixedTimeProvider.Initial.UtcDateTime, TimeSpan.FromMinutes(2), 1, false, Token)).Single();
        var lease = claimed.LeaseToken!.Value;
        await using OutboxDbContext competitor = new(options);
        var current = await competitor.Messages.SingleAsync(Token);
        current.Version++;
        await competitor.SaveChangesAsync(Token);

        // Act
        var completed = await store.CompleteAsync(message.Id, lease, FixedTimeProvider.Initial.UtcDateTime,
            FixedTimeProvider.Initial.UtcDateTime.AddDays(7), Token);

        // Assert
        completed.Should().BeFalse();
        owner.ChangeTracker.Entries<OutboxMessage>().Should().BeEmpty();
        (await competitor.Messages.AsNoTracking().SingleAsync(Token)).Status.Should().Be(OutboxStatus.Pending);
    }

    private sealed class BeforeSaveInterceptor(Func<Task> beforeSave) : SaveChangesInterceptor
    {
        public override async ValueTask<InterceptionResult<int>> SavingChangesAsync(
            DbContextEventData eventData, InterceptionResult<int> result, CancellationToken cancellationToken = default)
        {
            await beforeSave();
            return result;
        }
    }
}
