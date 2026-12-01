using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Tests.Support;
using MVFC.Outbox.Tests.Support.Interceptors;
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

        await using var competitor = new OutboxDbContext(options);

        var message = TestData.Message();

        competitor.Messages.Add(message);
        await competitor.SaveChangesAsync(Token);
        competitor.ChangeTracker.Clear();

        var winningStore = new EntityFrameworkOutboxPersistence<OutboxDbContext>(competitor);

        var interceptor = new BeforeSaveInterceptor(async () =>
        {
            var won = await winningStore.ClaimAsync(FixedTimeProvider.Initial.UtcDateTime, TimeSpan.FromMinutes(2), 1, false, Token);

            won.Should().ContainSingle();
        });

        var losingOptions = new DbContextOptionsBuilder<OutboxDbContext>().UseInMemoryDatabase(database, shared).AddInterceptors(interceptor).Options;

        await using var loser = new OutboxDbContext(losingOptions);

        var losingStore = new EntityFrameworkOutboxPersistence<OutboxDbContext>(loser);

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

        await using var owner = new OutboxDbContext(options);

        var message = TestData.Message();

        owner.Messages.Add(message);
        await owner.SaveChangesAsync(Token);

        var persistence = new EntityFrameworkOutboxPersistence<OutboxDbContext>(owner);

        var claimed = (await persistence.ClaimAsync(FixedTimeProvider.Initial.UtcDateTime, TimeSpan.FromMinutes(2), 1, false, Token)).Single();

        var lease = claimed.LeaseToken!.Value;

        await using var competitor = new OutboxDbContext(options);

        var current = await competitor.Messages.SingleAsync(Token);

        current.Version++;
        await competitor.SaveChangesAsync(Token);

        // Act
        var completed = await persistence.CompleteAsync(message.Id, lease, FixedTimeProvider.Initial.UtcDateTime,
            FixedTimeProvider.Initial.UtcDateTime.AddDays(7), Token);

        // Assert
        completed.Should().BeFalse();
        owner.ChangeTracker.Entries<OutboxMessage>().Should().BeEmpty();
        (await competitor.Messages.AsNoTracking().SingleAsync(Token)).Status.Should().Be(OutboxStatus.Pending);
    }
}
