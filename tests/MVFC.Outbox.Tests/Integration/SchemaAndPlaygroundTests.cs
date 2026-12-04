using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using MongoDB.Bson;
using MongoDB.Driver;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.MongoDB;
using MVFC.Outbox.MongoDB.EntityFrameworkCore;
using MVFC.Outbox.MongoDB.EntityFrameworkCore.Extensions;
using MVFC.Outbox.MongoDB.Extensions;
using MVFC.Outbox.MySql.Extensions;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.PostgreSql.Extensions;
using MVFC.Outbox.Publishing;
using MVFC.Outbox.Tests.Support;
using Xunit;

namespace MVFC.Outbox.Tests.Integration;

[Collection("Infrastructure")]
public sealed class SchemaAndPlaygroundTests(InfrastructureFixture fixture)
{
    private readonly InfrastructureFixture _fixture = fixture;

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoDriver)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Should_provision_idempotently_and_publish_with_the_configured_provider(ProviderKind kind)
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, kind);

        var arguments = Arguments(kind);

        var configuration = new ConfigurationBuilder().AddCommandLine(arguments).Build();

        var schemaServices = new ServiceCollection();

        var connection = configuration.GetConnectionString("Outbox")!;

        void mongoOptions(MongoOutboxOptions options)
        {
            options.ConnectionString = connection;
            options.DatabaseName = "outbox_contracts";
        }

        switch (kind)
        {
            case ProviderKind.PostgreSql:
                schemaServices.AddPostgreSqlOutboxSchema(connection);
                break;
            case ProviderKind.MySql:
                schemaServices.AddMySqlOutboxSchema(connection);
                break;
            case ProviderKind.MongoDriver:
                schemaServices.AddMongoDBOutboxSchema(mongoOptions);
                break;
            case ProviderKind.MongoEntityFramework:
                schemaServices.AddMongoDBEntityFrameworkOutboxSchema(mongoOptions);
                break;
        }

        await using var schemaProvider = schemaServices.BuildServiceProvider();

        await using var schemaScope = schemaProvider.CreateAsyncScope();

        var initializer = schemaScope.ServiceProvider.GetRequiredService<IOutboxSchemaInitializer>();

        // Act
        await initializer.InitializeAsync(Token);
        await initializer.InitializeAsync(Token);

        var services = new ServiceCollection();

        services.AddOutbox(configuration, outbox =>
        {
            outbox.ProducerOnly().MapAggregate<TestOrder, Guid>(order => order.Id, "order");

            switch (kind)
            {
                case ProviderKind.PostgreSql:
                    outbox.UsePostgreSql(connection);
                    break;
                case ProviderKind.MySql:
                    outbox.UseMySql(connection);
                    break;
                case ProviderKind.MongoDriver:
                    outbox.UseMongoDB(mongoOptions);
                    break;
                case ProviderKind.MongoEntityFramework:
                    outbox.UseMongoDBEntityFramework(mongoOptions);
                    break;
            }
        });

        await using var provider = services.BuildServiceProvider();

        await using var scope = provider.CreateAsyncScope();

        var publisher = scope.ServiceProvider.GetRequiredService<IOutboxPublisher>();

        await publisher.For(new TestOrder(Guid.NewGuid(), "BRL")).To(TestData.TopicId).EnqueueAsync(Token);
        await publisher.ForEach(
        [
            new TestOrder(Guid.NewGuid(), "BRL"),
            new TestOrder(Guid.NewGuid(), "BRL")
        ]).To(TestData.TopicId).EnqueueAsync(Token);

        if (kind is ProviderKind.PostgreSql or ProviderKind.MySql)
            await scope.ServiceProvider.GetRequiredService<OutboxDbContext>().SaveChangesAsync(Token);
        else if (kind == ProviderKind.MongoEntityFramework)
            await scope.ServiceProvider.GetRequiredService<MongoOutboxDbContext>().SaveChangesAsync(Token);

        // Assert
        var messages = await harness.ReadAsync();

        messages.Should().HaveCount(3);
        messages.Should().OnlyContain(x => x.AggregateType == "order" && x.Payload.Contains("BRL"));

        if (kind is ProviderKind.PostgreSql or ProviderKind.MySql)
            (await harness.Services.GetRequiredService<OutboxDbContext>().Messages.CountAsync(Token)).Should().Be(3);
        else if (kind == ProviderKind.MongoEntityFramework)
            (await harness.Services.GetRequiredService<MongoOutboxDbContext>().Messages.CountAsync(Token)).Should().Be(3);
    }

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    public async Task Should_create_a_missing_outbox_table_and_repair_a_missing_index_without_changing_business_tables(ProviderKind kind)
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, kind);

        harness.Context.Orders.Add(new BusinessRecord()
        {
            Id = "preserved",
            Name = "business state"
        });
        await harness.Context.SaveChangesAsync(Token);
        await harness.Context.Database.ExecuteSqlRawAsync("DROP TABLE outbox", Token);

        var initializer = harness.Services.GetRequiredService<IOutboxSchemaInitializer>();

        // Act
        await initializer.InitializeAsync(Token);

        var dropIndex = kind == ProviderKind.PostgreSql ? "DROP INDEX ix_outbox_aggregate" : "DROP INDEX ix_outbox_aggregate ON outbox";

        await harness.Context.Database.ExecuteSqlRawAsync(dropIndex, Token);
        await initializer.InitializeAsync(Token);
        await initializer.InitializeAsync(Token);

        // Assert
        (await harness.Context.Orders.CountAsync(Token)).Should().Be(1);

        var context = harness.Services.GetRequiredService<OutboxDbContext>();

        (await context.Messages.CountAsync(Token)).Should().Be(0);

        var queries = harness.Services.GetRequiredService<RelationalOutboxSchemaQueries>();

        var sql = string.Format(System.Globalization.CultureInfo.InvariantCulture, queries.IndexExistsSql, "ix_outbox_aggregate");

        (await context.Database.SqlQueryRaw<int>(sql).SingleAsync(Token)).Should().BeGreaterThan(0);
    }

    [Fact]
    public async Task Should_create_the_native_mongo_ttl_index_and_store_numeric_statuses()
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, ProviderKind.MongoDriver);

        await harness.StageAndCommitAsync(TestData.Message());

        // Act
        using var cursor = await harness.MongoDatabase.GetCollection<BsonDocument>("outbox").Indexes.ListAsync(Token);

        var indexes = await cursor.ToListAsync(Token);

        var document = await harness.MongoDatabase.GetCollection<BsonDocument>("outbox")
            .Find(FilterDefinition<BsonDocument>.Empty).SingleAsync(Token);

        // Assert
        var ttl = indexes.Single(x => x["name"] == "ix_outbox_ttl");

        ttl["expireAfterSeconds"].ToInt32().Should().Be(0);
        ttl["key"].AsBsonDocument.Names.Should().Equal("ExpiresAtUtc");
        document["Status"].BsonType.Should().Be(BsonType.Int32);
        document["EventType"].AsBsonBinaryData.SubType.Should().Be(BsonBinarySubType.UuidStandard);
    }

    private string[] Arguments(ProviderKind kind)
    {
        var provider = kind switch
        {
            ProviderKind.PostgreSql => "PostgreSql",
            ProviderKind.MySql => "MySql",
            ProviderKind.MongoDriver => "MongoDB",
            _ => "MongoDB.EntityFrameworkCore"
        };

        var connection = kind switch
        {
            ProviderKind.PostgreSql => _fixture.PostgreSql.GetConnectionString(),
            ProviderKind.MySql => _fixture.MySql.GetConnectionString(),
            _ => _fixture.Mongo.GetConnectionString()
        };

        return
        [
            "--Outbox:Provider=" + provider, "--ConnectionStrings:Outbox=" + connection,
            "--Outbox:Database=outbox_contracts", "--Outbox:Collection=outbox",
            "--Outbox:Topics:" + TestData.TopicId + "=orders-created",
            "--Outbox:Mode=ConsumerProducer", "--Outbox:PubSub:ProjectId=outbox-tests",
            "--Outbox:PubSub:EmulatorDetection=EmulatorOnly", "--Outbox:PubSub:AutoProvision=true",
            "--Playground:TopicId=" + TestData.TopicId, "--Playground:Count=2"
        ];
    }
}
