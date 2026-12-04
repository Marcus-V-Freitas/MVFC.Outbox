using System.Text.RegularExpressions;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using MongoDB.Bson;
using MongoDB.Driver;
using MVFC.Outbox.Tests.Support;
using Xunit;

namespace MVFC.Outbox.Tests.Integration;

[Collection("Infrastructure")]
public sealed class MessageSchemaMigrationTests(InfrastructureFixture fixture)
{
    private readonly InfrastructureFixture _fixture = fixture;

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(ProviderKind.PostgreSql, "PostgreSql")]
    [InlineData(ProviderKind.MySql, "MySql")]
    public async Task Should_migrate_existing_relational_rows_using_the_documented_script(ProviderKind kind, string package)
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, kind);

        var original = TestData.Message();

        original.Attributes = "{\"source\":\"migration\"}";
        original.RetryCount = 2;
        original.Error = "ExecutionTimeout";
        await harness.StageAndCommitAsync(original);
        harness.Context.ChangeTracker.Clear();

        var previousSchema = kind == ProviderKind.PostgreSql
            ? "ALTER TABLE outbox RENAME COLUMN \"EventType\" TO \"TopicId\"; " +
              "ALTER TABLE outbox RENAME COLUMN \"Attributes\" TO \"AttributesJson\"; " +
              "ALTER TABLE outbox RENAME COLUMN \"RetryCount\" TO \"Attempts\"; " +
              "ALTER TABLE outbox RENAME COLUMN \"Error\" TO \"LastErrorCode\"; " +
              "ALTER TABLE outbox DROP COLUMN \"ClaimedAtUtc\";"
            : "ALTER TABLE outbox RENAME COLUMN `EventType` TO `TopicId`, " +
              "RENAME COLUMN `Attributes` TO `AttributesJson`, " +
              "RENAME COLUMN `RetryCount` TO `Attempts`, " +
              "RENAME COLUMN `Error` TO `LastErrorCode`, DROP COLUMN `ClaimedAtUtc`;";

        await harness.Context.Database.ExecuteSqlRawAsync(previousSchema, Token);

        var migration = ReadScript(package, "sql");

        // Act
        await harness.Context.Database.ExecuteSqlRawAsync(migration, Token);

        var restored = (await harness.ReadAsync()).Single();

        var claimed = (await harness.Persistence.ClaimAsync(FixedTimeProvider.Initial.UtcDateTime, TimeSpan.FromMinutes(2), 1, false, Token)).Single();

        // Assert
        restored.Should().BeEquivalentTo(original);
        restored.ClaimedAtUtc.Should().BeNull();
        claimed.ClaimedAtUtc.Should().Be(FixedTimeProvider.Initial.UtcDateTime);
        claimed.RetryCount.Should().Be(2);
        claimed.Error.Should().Be("ExecutionTimeout");
    }

    [Theory]
    [InlineData(ProviderKind.MongoDriver, "MongoDB")]
    [InlineData(ProviderKind.MongoEntityFramework, "MongoDB.EntityFrameworkCore")]
    public async Task Should_migrate_existing_mongo_documents_and_allow_reruns(ProviderKind kind, string package)
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, kind);

        var original = TestData.Message();

        original.Attributes = "{\"source\":\"migration\"}";
        original.RetryCount = 2;
        original.Error = "ExecutionTimeout";
        await harness.StageAndCommitAsync(original);

        var collection = harness.MongoDatabase.GetCollection<BsonDocument>("outbox");

        await collection.UpdateOneAsync(FilterDefinition<BsonDocument>.Empty, Builders<BsonDocument>.Update
            .Rename("EventType", "TopicId")
            .Rename("Attributes", "AttributesJson")
            .Rename("RetryCount", "Attempts")
            .Rename("Error", "LastErrorCode")
            .Unset("ClaimedAtUtc"), cancellationToken: Token);

        var migration = ReadScript(package, "javascript");

        // Act
        var first = await RunMongoScriptAsync(migration);

        var repeated = await RunMongoScriptAsync(migration);

        // Assert
        first.ExitCode.Should().Be(0, first.Error);
        repeated.ExitCode.Should().Be(0, repeated.Error);

        var restored = (await harness.ReadAsync()).Single();

        restored.Should().BeEquivalentTo(original);
        restored.ClaimedAtUtc.Should().BeNull();
    }

    [Fact]
    public async Task Should_reject_mongo_field_collisions_without_overwriting_either_value()
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, ProviderKind.MongoDriver);

        var original = TestData.Message();

        await harness.StageAndCommitAsync(original);

        var collection = harness.MongoDatabase.GetCollection<BsonDocument>("outbox");

        var conflicting = Guid.NewGuid();

        await collection.UpdateOneAsync(FilterDefinition<BsonDocument>.Empty,
            Builders<BsonDocument>.Update.Set("TopicId", new BsonBinaryData(conflicting, GuidRepresentation.Standard)), cancellationToken: Token);

        var migration = ReadScript("MongoDB", "javascript");

        // Act
        var exitCode = await RunMongoScriptAsync(migration);

        var unchanged = await collection.Find(FilterDefinition<BsonDocument>.Empty).SingleAsync(Token);

        // Assert
        exitCode.ExitCode.Should().NotBe(0);
        exitCode.Error.Should().Contain("Conflicting fields: TopicId / EventType");
        unchanged["TopicId"].AsGuid.Should().Be(conflicting);
        unchanged["EventType"].AsGuid.Should().Be(original.EventType);
        unchanged.Contains("Attributes").Should().BeTrue();
        unchanged.Contains("AttributesJson").Should().BeFalse();
    }

    private async Task<(long ExitCode, string Error)> RunMongoScriptAsync(string script)
    {
        var connection = new MongoUrlBuilder(_fixture.Mongo.GetConnectionString());

        var result = await _fixture.Mongo.ExecAsync(
            ["mongosh", "--username", connection.Username!, "--password", connection.Password!,
                "--authenticationDatabase", "admin", "--quiet", "--eval", "db = db.getSiblingDB('outbox_contracts');\n" + script], Token);

        return (result.ExitCode ?? throw new InvalidOperationException("The migration process did not return an exit code."), result.Stderr);
    }

    private static string ReadScript(string package, string language)
    {
        var document = File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "SchemaMigrations", package + ".md"));

        var section = document[document.IndexOf("## Upgrading to 6.0.0", StringComparison.Ordinal)..];

        return Regex.Match(section, "```" + language + @"\r?\n(?<script>.*?)```", RegexOptions.Singleline, TimeSpan.FromSeconds(1))
            .Groups["script"].Value;
    }
}
