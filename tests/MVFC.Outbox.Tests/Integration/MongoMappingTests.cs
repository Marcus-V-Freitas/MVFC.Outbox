using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using MongoDB.Driver;
using MVFC.Outbox.Messages;
using MVFC.Outbox.MongoDB;
using MVFC.Outbox.MongoDB.EntityFrameworkCore;
using MVFC.Outbox.Tests.Support;
using Xunit;

namespace MVFC.Outbox.Tests.Integration;

[Collection("Infrastructure")]
public sealed class MongoMappingTests(InfrastructureFixture fixture)
{
    private readonly InfrastructureFixture _fixture = fixture;

    [Theory]
    [InlineData("field")]
    [InlineData("converter")]
    [InlineData("representation")]
    [InlineData("shadow")]
    public async Task Should_preserve_custom_EF_mappings_during_worker_execution(string mapping)
    {
        // Arrange
        using var client = new MongoClient(_fixture.Mongo.GetConnectionString());

        var token = TestContext.Current.CancellationToken;

        const string database = "outbox_custom_mapping";

        await client.DropDatabaseAsync(database, token);

        await using DbContext context = mapping switch
        {
            "field" => new RenamedMongoOutboxContext(new DbContextOptionsBuilder<RenamedMongoOutboxContext>().UseMongoDB(client, database).Options),
            "converter" => new ConvertedMongoOutboxContext(new DbContextOptionsBuilder<ConvertedMongoOutboxContext>().UseMongoDB(client, database).Options),
            "representation" => new RepresentedMongoOutboxContext(new DbContextOptionsBuilder<RepresentedMongoOutboxContext>().UseMongoDB(client, database).Options),
            _ => new ShadowMongoOutboxContext(new DbContextOptionsBuilder<ShadowMongoOutboxContext>().UseMongoDB(client, database).Options),
        };

        var persistence = new MongoEntityFrameworkOutboxPersistence<DbContext>(context, client, new MongoOutboxOptions() { DatabaseName = database });

        var message = TestData.Message();

        await persistence.StageAsync([message], token);
        await context.SaveChangesAsync(token);
        context.ChangeTracker.Clear();

        var now = FixedTimeProvider.Initial.UtcDateTime;

        // Act
        var claimed = (await persistence.ClaimAsync(now, TimeSpan.FromMinutes(2), 1, false, token)).Single();

        var completed = await persistence.CompleteAsync(claimed.Id, claimed.LeaseToken!.Value, now, now.AddDays(7), token);

        var stored = await persistence.ReadExecutionAsync(message.Id, token);

        // Assert
        completed.Should().BeTrue();
        stored!.Payload.Should().Be(message.Payload);
        stored.AggregateType.Should().Be(message.AggregateType);
        stored.ClaimedAtUtc.Should().Be(now);
        stored.Status.Should().Be(OutboxStatus.Processed);
        stored.Version.Should().Be(2);
    }
}
