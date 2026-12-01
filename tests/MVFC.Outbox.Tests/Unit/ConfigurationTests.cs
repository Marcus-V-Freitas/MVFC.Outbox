using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.GcpPubSub;
using MVFC.Outbox.GcpPubSub.Extensions;
using MVFC.Outbox.MongoDB;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Publishing;
using MVFC.Outbox.Tests.Support;
using MVFC.Outbox.Transport;
using NSubstitute;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class ConfigurationTests
{
    [Theory]
    [InlineData(null, "pubsub://default-project/orders")]
    [InlineData("another-project", "pubsub://another-project/orders")]
    public void Should_resolve_an_optional_project_without_changing_the_default(string? projectId, string expected)
    {
        // Arrange
        var options = new GcpPubSubOutboxOptions() { ProjectId = "default-project" };

        var resolver = new GcpPubSubEndpointResolver(options);

        // Act
        var destination = resolver.Resolve("orders", projectId);

        // Assert
        destination.Should().Be(new Uri(expected));
        resolver.Resolve("orders").Should().Be(new Uri("pubsub://default-project/orders"));
        options.ProjectId.Should().Be("default-project");
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    [InlineData(6)]
    [InlineData(7)]
    [InlineData(8)]
    [InlineData(9)]
    [InlineData(10)]
    [InlineData(11)]
    [InlineData(12)]
    [InlineData(13)]
    [InlineData(14)]
    [InlineData(15)]
    [InlineData(16)]
    public void Should_reject_each_invalid_operational_limit(int scenario)
    {
        // Arrange
        var options = TestData.Options();

        Action<OutboxOptions>[] invalidate =
        [
            x => x.BatchSize = 0, x => x.MaximumEnqueueBatchSize = 0, x => x.MaximumPayloadBytes = 0,
            x => x.MaximumAttempts = 0, x => x.FreshBatchesBeforeRetry = 0, x => x.CleanupBatchSize = 0,
            x => x.PollInterval = TimeSpan.Zero, x => x.PublishTimeout = TimeSpan.Zero,
            x => x.LeaseDuration = x.PublishTimeout, x => x.InitialRetryDelay = TimeSpan.Zero,
            x => x.MaximumRetryDelay = TimeSpan.FromMilliseconds(1), x => x.ProcessedRetention = TimeSpan.Zero,
            x => x.CleanupInterval = TimeSpan.Zero, x => x.Mode = (OutboxMode)99,
            x => x.Topics.Clear(), x => x.Topics = new Dictionary<Guid, string> { [Guid.Empty] = "topic" },
            x => x.Topics[TestData.TopicId] = " "
        ];

        options.EnableLeaseRenewal = false;
        invalidate[scenario](options);

        // Act
        var act = options.Validate;

        // Assert
        act.Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public void Should_bind_guid_topics_and_register_only_the_producer()
    {
        // Arrange
        var services = Services();

        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Outbox:Topics:" + TestData.TopicId] = "configured-topic",
            ["Outbox:BatchSize"] = "3"
        }).Build();

        // Act
        services.AddOutbox(configuration, builder => builder.ProducerOnly()
            .UsePersistence<EntityFrameworkOutboxPersistence<OutboxDbContext>>().MapAggregate<TestOrder, Guid>(x => x.Id, "order"));

        using var provider = services.BuildServiceProvider();

        using var scope = provider.CreateScope();

        // Assert
        provider.GetRequiredService<OutboxOptions>().Topics[TestData.TopicId].Should().Be("configured-topic");
        provider.GetRequiredService<OutboxOptions>().BatchSize.Should().Be(3);
        provider.GetServices<IHostedService>().Should().BeEmpty();
        scope.ServiceProvider.GetRequiredService<IOutboxPublisher>().Should().BeOfType<OutboxPublisher>();
    }

    [Fact]
    public void Should_register_a_worker_for_consumer_producer_mode()
    {
        // Arrange
        var services = Services();

        services.AddSingleton(Substitute.For<IOutboxTransport>());

        // Act
        Add(services, builder => builder.ConsumerProducer().UsePersistence<EntityFrameworkOutboxPersistence<OutboxDbContext>>());

        using var provider = services.BuildServiceProvider();

        // Assert
        provider.GetServices<IHostedService>().Should().ContainSingle().Which.Should().BeOfType<OutboxWorker>();
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    public void Should_reject_ambiguous_or_incomplete_registration(int scenario)
    {
        // Arrange
        var services = Services();

        // Act
        Action act = scenario switch
        {
            0 => () => Add(services, _ =>
            {
            }),
            1 => () => Add(services, builder => builder.ConsumerProducer().UsePersistence<EntityFrameworkOutboxPersistence<OutboxDbContext>>()),
            _ => () => Add(services, builder => builder.UsePersistence<EntityFrameworkOutboxPersistence<OutboxDbContext>>()
                .UsePersistence<EntityFrameworkOutboxPersistence<OutboxDbContext>>())
        };

        // Assert
        act.Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public void Should_reject_duplicate_add_outbox_calls()
    {
        // Arrange
        var services = Services();

        Add(services, builder => builder.UsePersistence<EntityFrameworkOutboxPersistence<OutboxDbContext>>());

        // Act
        var act = () => Add(services, builder => builder.UsePersistence<EntityFrameworkOutboxPersistence<OutboxDbContext>>());

        // Assert
        act.Should().Throw<InvalidOperationException>();
    }

    [Theory]
    [InlineData("")]
    [InlineData(" ")]
    [InlineData("projects/project/topics/topic")]
    public void Should_validate_gcp_project_and_topic_ids(string topic)
    {
        // Arrange
        var builder = new OutboxBuilder(new ServiceCollection(), TestData.Options(), new Aggregates.AggregateRegistry());

        // Act
        builder.Options.Topics[TestData.TopicId] = topic;

        var invalidTopic = () => builder.UseGcpPubSub(x => x.ProjectId = "project");

        // Assert
        invalidTopic.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void Should_register_production_pubsub_without_emulator_credentials()
    {
        // Arrange
        var builder = new OutboxBuilder(new ServiceCollection(), TestData.Options(), new Aggregates.AggregateRegistry());

        // Act
        builder.UseGcpPubSub(x => x.ProjectId = "project");

        // Assert
        builder.Services.Should().Contain(x => x.ServiceType == typeof(IOutboxTransport));
        new GcpPubSubEndpointResolver(new GcpPubSubOutboxOptions()
        {
            ProjectId = "project"
        }).Resolve("orders")
            .Should().Be(new Uri("pubsub://project/orders"));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    public void Should_validate_mongo_options_and_session_state(int invalidField)
    {
        // Arrange
        var options = new MongoOutboxOptions();

        var session = new MongoOutboxSession();

        var handle = Substitute.For<global::MongoDB.Driver.IClientSessionHandle>();

        handle.IsInTransaction.Returns(false);

        // Act
        var invalidSession = () => session.Enlist(handle);

        if (invalidField == 0)
            options.ConnectionString = "";
        else if (invalidField == 1)
            options.DatabaseName = "";
        else
            options.CollectionName = "";

        var invalidConnection = options.Validate;

        // Assert
        invalidSession.Should().Throw<InvalidOperationException>();
        invalidConnection.Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public void Should_reject_an_empty_gcp_project()
    {
        // Arrange
        var builder = new OutboxBuilder(new ServiceCollection(), TestData.Options(), new Aggregates.AggregateRegistry());

        // Act
        var act = () => builder.UseGcpPubSub(_ =>
        {
        });

        // Assert
        act.Should().Throw<ArgumentException>();
    }

    private static ServiceCollection Services()
    {
        var services = new ServiceCollection();

        services.AddDbContext<OutboxDbContext>(x => x.UseInMemoryDatabase(Guid.NewGuid().ToString()));

        return services;
    }

    private static void Add(IServiceCollection services, Action<OutboxBuilder> configure) =>
        services.AddOutbox(new ConfigurationBuilder().Build(), builder =>
        {
            builder.Options.Topics = TestData.Options().Topics;
            configure(builder);
        });
}
