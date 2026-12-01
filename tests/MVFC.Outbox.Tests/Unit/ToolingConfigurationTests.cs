using FluentAssertions;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.GcpPubSub;
using MVFC.Outbox.GcpPubSub.Extensions;
using MVFC.Outbox.MongoDB;
using MVFC.Outbox.MongoDB.EntityFrameworkCore;
using MVFC.Outbox.MongoDB.EntityFrameworkCore.Extensions;
using MVFC.Outbox.MongoDB.Extensions;
using MVFC.Outbox.MySql;
using MVFC.Outbox.MySql.Extensions;
using MVFC.Outbox.PostgreSql;
using MVFC.Outbox.PostgreSql.Extensions;
using MVFC.Outbox.Tests.Support;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class ToolingConfigurationTests
{
    [Theory]
    [InlineData("PostgreSql", typeof(ArgumentException))]
    [InlineData("MySql", typeof(ArgumentException))]
    [InlineData("MongoDB", typeof(InvalidOperationException))]
    [InlineData("MongoEF", typeof(InvalidOperationException))]
    public void Should_reject_missing_connections_in_each_provider_schema_registration(string provider, Type expectedException)
    {
        // Arrange
        ServiceCollection services = new();
        Action action = provider switch
        {
            "PostgreSql" => () => services.AddPostgreSqlOutboxSchema(""),
            "MySql" => () => services.AddMySqlOutboxSchema(""),
            "MongoDB" => () => services.AddMongoDBOutboxSchema(options => options.ConnectionString = ""),
            _ => () => services.AddMongoDBEntityFrameworkOutboxSchema(options => options.ConnectionString = "")
        };

        // Act / Assert
        action.Should().Throw<Exception>().Which.Should().BeOfType(expectedException);
    }

    [Fact]
    public void Should_use_default_mongo_database_and_collection_names()
    {
        // Arrange
        ServiceCollection services = new();

        // Act
        services.AddMongoDBOutboxSchema(options => options.ConnectionString = "mongodb://localhost:27017");
        using var provider = services.BuildServiceProvider();

        // Assert
        var options = provider.GetRequiredService<MongoOutboxOptions>();
        options.DatabaseName.Should().Be("outbox");
        options.CollectionName.Should().Be("outbox");
        services.Should().NotContain(service => service.ServiceType == typeof(Microsoft.Extensions.Hosting.IHostedService));
    }

    [Fact]
    public void Should_reject_a_non_guid_configuration_key()
    {
        // Arrange
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Outbox:Topics:not-a-guid"] = "topic"
        }).Build();

        // Act
        var act = () => new ServiceCollection().AddOutbox(configuration, _ => { });

        // Assert
        act.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void Should_reject_an_unknown_emulator_detection_mode()
    {
        // Arrange
        OutboxBuilder builder = new(new ServiceCollection(), TestData.Options(), new());

        // Act
        var act = () => builder.UseGcpPubSub(options =>
        {
            options.ProjectId = "project";
            options.EmulatorDetection = (Google.Api.Gax.EmulatorDetection)99;
        });

        // Assert
        act.Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public void Should_reject_a_guid_topic_without_a_physical_name()
    {
        // Arrange
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Outbox:Topics:" + TestData.TopicId] = null
        }).Build();

        // Act
        var act = () => new ServiceCollection().AddOutbox(configuration, _ => { });

        // Assert
        act.Should().Throw<InvalidOperationException>();
    }

    [Theory]
    [InlineData("a6d21ecc-9cd9-4486-8174-e7f3cae7acb8", null)]
    [InlineData("00000000-0000-0000-0000-000000000000", "order")]
    public void Should_reject_invalid_handler_route_configuration(string key, string? alias)
    {
        // Arrange
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Outbox:HandlerRoutes:" + key] = alias
        }).Build();

        // Act
        var act = () => new ServiceCollection().AddOutbox(configuration, _ => { });

        // Assert
        act.Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public void Should_reject_a_handler_route_key_that_is_not_a_guid()
    {
        // Arrange
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Outbox:HandlerRoutes:invalid"] = "order"
        }).Build();

        // Act
        var act = () => new ServiceCollection().AddOutbox(configuration, _ => { });

        // Assert
        act.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void Should_allow_handler_only_options_without_broker_topics()
    {
        // Arrange
        OutboxOptions options = new();
        options.HandlerRoutes.Add(Guid.Parse("a6d21ecc-9cd9-4486-8174-e7f3cae7acb8"), "order");

        // Act
        var act = options.Validate;

        // Assert
        act.Should().NotThrow();
    }
}
