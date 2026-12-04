using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using MongoDB.Driver;
using MVFC.Outbox.MongoDB;
using MVFC.Outbox.MongoDB.EntityFrameworkCore;
using MVFC.Outbox.MySql;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.PostgreSql;
using MVFC.Outbox.Tests.Support;
using Xunit;

namespace MVFC.Outbox.Tests.Integration;

[Collection("Infrastructure")]
public sealed class FilteredPersistenceTests(InfrastructureFixture fixture)
{
    private readonly InfrastructureFixture _fixture = fixture;

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Worker_should_preserve_application_query_filters(ProviderKind kind)
    {
        // Arrange
        using var client = new MongoClient(_fixture.Mongo.GetConnectionString());

        var options = new DbContextOptionsBuilder<FilteredOutboxContext>();

        const string database = "outbox_query_filters";

        if (kind == ProviderKind.PostgreSql)
        {
            options.UseNpgsql(_fixture.PostgreSql.GetConnectionString());
        }
        else if (kind == ProviderKind.MySql)
        {
            options.UseMySQL(_fixture.MySql.GetConnectionString());
        }
        else
        {
            options.UseMongoDB(client, database);
        }

        await using var context = new FilteredOutboxContext(options.Options);

        var token = TestContext.Current.CancellationToken;

        await context.Database.EnsureDeletedAsync(token);
        await context.Database.EnsureCreatedAsync(token);

        IOutboxExecutionPersistence persistence = kind switch
        {
            ProviderKind.PostgreSql => new PostgreSqlOutboxPersistence<FilteredOutboxContext>(context),
            ProviderKind.MySql => new MySqlOutboxPersistence<FilteredOutboxContext>(context),
            _ => new MongoEntityFrameworkOutboxPersistence<FilteredOutboxContext>(context, client, new MongoOutboxOptions() { DatabaseName = database }),
        };

        var visible = TestData.Message();

        visible.AggregateType = "visible";

        var hidden = TestData.Message(100);

        hidden.AggregateType = "hidden";

        await persistence.StageAsync([visible, hidden], token);
        await context.SaveChangesAsync(token);
        context.ChangeTracker.Clear();

        var now = FixedTimeProvider.Initial.UtcDateTime;

        // Act
        var claimed = await persistence.ClaimAsync(now, TimeSpan.FromMinutes(2), 10, false, token);

        var hiddenState = await persistence.ReadExecutionAsync(hidden.Id, token);

        // Assert
        claimed.Should().ContainSingle().Which.Id.Should().Be(visible.Id);
        hiddenState.Should().BeNull();
        (await persistence.CompleteAsync(hidden.Id, Guid.NewGuid(), now, now.AddDays(1), token)).Should().BeFalse();
    }
}
