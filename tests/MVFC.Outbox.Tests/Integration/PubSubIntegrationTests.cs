using FluentAssertions;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;
using Grpc.Core;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MongoDB.Bson;
using MongoDB.Driver;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.GcpPubSub;
using MVFC.Outbox.GcpPubSub.Extensions;
using MVFC.Outbox.Messages;
using MVFC.Outbox.MongoDB.Extensions;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Publishing;
using MVFC.Outbox.Tests.Support;
using MVFC.Outbox.Wolverine;
using Xunit;

namespace MVFC.Outbox.Tests.Integration;

[Collection("Infrastructure")]
public sealed class PubSubIntegrationTests(InfrastructureFixture fixture)
{
    private readonly InfrastructureFixture _fixture = fixture;

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Should_publish_a_default_message_and_an_overridden_batch_concurrently_without_changing_the_default()
    {
        // Arrange
        var topic = "projects-" + Guid.NewGuid().ToString("N");

        var publisherApi = await new PublisherServiceApiClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOnly }.BuildAsync(Token);

        var subscriberApi = await new SubscriberServiceApiClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOnly }.BuildAsync(Token);

        var counts = new Dictionary<string, int>() { ["outbox-tests"] = 1, ["another-project"] = 2 };

        foreach (var project in counts.Keys)
        {
            var topicName = new TopicName(project, topic);

            await publisherApi.CreateTopicAsync(new Topic { TopicName = topicName }, Token);
            await subscriberApi.CreateSubscriptionAsync(new Subscription
            {
                SubscriptionName = new SubscriptionName(project, topic + "-test"),
                TopicAsTopicName = topicName,
                AckDeadlineSeconds = 30
            }, Token);
        }

        using var host = BuildHost(topic, autoProvision: false);

        await host.StartAsync(Token);

        await using var scope = host.Services.CreateAsyncScope();

        var publisher = scope.ServiceProvider.GetRequiredService<IOutboxPublisher>();

        await publisher.For(TestData.Order()).To(TestData.TopicId)
            .WithAttributes(new Dictionary<string, string> { ["target"] = "outbox-tests" }).EnqueueAsync(Token);
        await publisher.ForEach(new[] { TestData.Order(), TestData.Order() }).To(TestData.TopicId)
            .WithProjectId("another-project")
            .WithAttributes(new Dictionary<string, string> { ["target"] = "another-project" }).EnqueueAsync(Token);

        // Act
        var result = await scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token);

        // Assert
        result.Published.Should().Be(3);
        host.Services.GetRequiredService<GcpPubSubOutboxOptions>().ProjectId.Should().Be("outbox-tests");

        foreach (var expected in counts)
        {
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);

            timeout.CancelAfter(TimeSpan.FromSeconds(30));

            List<ReceivedMessage> received = [];

            while (received.Count < expected.Value)
            {
                var delivery = await subscriberApi.PullAsync(new PullRequest
                {
                    SubscriptionAsSubscriptionName = new SubscriptionName(expected.Key, topic + "-test"),
                    MaxMessages = expected.Value - received.Count
                }, timeout.Token);

                received.AddRange(delivery.ReceivedMessages);
            }
            received.Should().HaveCount(expected.Value).And.OnlyContain(message => message.Message.Attributes["target"] == expected.Key);
            received.Select(message => message.Message.Attributes["outbox-message-id"]).Should().OnlyHaveUniqueItems();
        }
        await host.StopAsync(Token);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("another-project")]
    public async Task Should_publish_json_and_metadata_and_mark_the_outbox_only_after_broker_acceptance(string? projectId)
    {
        // Arrange
        var topic = "orders-" + Guid.NewGuid().ToString("N");

        var publisherApi = await new PublisherServiceApiClientBuilder
        {
            EmulatorDetection = EmulatorDetection.EmulatorOnly
        }.BuildAsync(Token);

        var subscriberApi = await new SubscriberServiceApiClientBuilder
        {
            EmulatorDetection = EmulatorDetection.EmulatorOnly
        }.BuildAsync(Token);

        var topicName = new TopicName(projectId ?? "outbox-tests", topic);

        await publisherApi.CreateTopicAsync(new Topic { TopicName = topicName }, Token);

        var subscription = new SubscriptionName(projectId ?? "outbox-tests", topic + "-test");

        await subscriberApi.CreateSubscriptionAsync(new Subscription
        {
            SubscriptionName = subscription,
            TopicAsTopicName = topicName,
            AckDeadlineSeconds = 30
        }, Token);

        using var host = BuildHost(topic, autoProvision: false);

        await host.StartAsync(Token);

        await using var scope = host.Services.CreateAsyncScope();

        var publisher = scope.ServiceProvider.GetRequiredService<IOutboxPublisher>();

        var receipt = await publisher.For(TestData.Order()).To(TestData.TopicId)
            .WithProjectId(projectId)
            .WithAttributes(new Dictionary<string, string> { ["source"] = "checkout", ["trace-id"] = "trace-123" })
            .EnqueueAsync(Token);

        // Act
        var dispatch = await scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token);

        dispatch.Published.Should().Be(1);

        using var pullTimeout = CancellationTokenSource.CreateLinkedTokenSource(Token);

        pullTimeout.CancelAfter(TimeSpan.FromSeconds(30));

        var delivery = await subscriberApi.PullAsync(new PullRequest
        {
            SubscriptionAsSubscriptionName = subscription,
            MaxMessages = 1
        }, pullTimeout.Token);

        // Assert
        dispatch.Published.Should().Be(1);
        delivery.ReceivedMessages.Should().ContainSingle();

        var message = delivery.ReceivedMessages.Single().Message;

        message.Attributes.Should().ContainKeys("outbox-message-id", "aggregate-type", "source", "trace-id");
        message.Data.ToStringUtf8().Should().Contain("\"name\"");
        message.Attributes["outbox-message-id"].Should().Be(receipt.MessageIds.Single().ToString("D"));
        message.Attributes["aggregate-type"].Should().Be("order");
        message.Attributes["source"].Should().Be("checkout");
        message.Attributes["trace-id"].Should().Be("trace-123");

        var database = scope.ServiceProvider.GetRequiredService<IMongoClient>().GetDatabase("outbox_pubsub");

        var persisted = await database.GetCollection<BsonDocument>("outbox")
            .Find(FilterDefinition<BsonDocument>.Empty).ToListAsync(Token);

        persisted.Should().ContainSingle();
        persisted.Single()["Status"].AsInt32.Should().Be((int)OutboxStatus.Processed);
        persisted.Single().ToJson().Should().NotContain(topic);
        await host.StopAsync(Token);
    }

    [Theory]
    [InlineData("null")]
    [InlineData("{invalid")]
    public async Task Should_keep_corrupted_attributes_as_a_retryable_failure(string json)
    {
        // Arrange
        using var host = BuildHost("attributes-" + Guid.NewGuid().ToString("N"), autoProvision: false);

        await host.StartAsync(Token);

        await using var scope = host.Services.CreateAsyncScope();

        var message = TestData.Message();

        message.Attributes = json;
        await scope.ServiceProvider.GetRequiredService<IOutboxPersistence>().StageAsync([message], Token);

        // Act
        var result = await scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token);

        // Assert
        result.Failed.Should().Be(1);

        var error = (await scope.ServiceProvider.GetRequiredService<IOutboxPersistence>().GetErrorsAsync(1, Token)).Single();

        error.Error.Should().Be(nameof(System.Text.Json.JsonException));
        error.IsTerminal.Should().BeFalse();
        await host.StopAsync(Token);
    }

    [Fact]
    public async Task Should_keep_a_failed_publication_durable_and_apply_backoff()
    {
        // Arrange
        using var host = BuildHost("missing-" + Guid.NewGuid().ToString("N"), autoProvision: false);

        await host.StartAsync(Token);

        await using var scope = host.Services.CreateAsyncScope();

        await scope.ServiceProvider.GetRequiredService<IOutboxPublisher>()
            .For(TestData.Order()).To(TestData.TopicId).EnqueueAsync(Token);

        // Act
        var dispatch = await scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token);

        // Assert
        dispatch.Should().Be(new OutboxDispatchResult(1, 0, 1, 0));

        var errors = await scope.ServiceProvider.GetRequiredService<IOutboxPersistence>().GetErrorsAsync(1, Token);

        errors.Should().ContainSingle();
        errors.Single().Error.Should().Be(nameof(RpcException));
        errors.Single().NextAttemptAtUtc.Should().BeAfter(FixedTimeProvider.Initial.UtcDateTime);
        errors.Single().ExpiresAtUtc.Should().BeNull();
        await host.StopAsync(Token);
    }

    [Fact]
    public async Task Should_provision_a_topic_through_the_wolverine_transport()
    {
        // Arrange
        using var host = BuildHost("provisioned-" + Guid.NewGuid().ToString("N"), autoProvision: true, customSender: false);

        await host.StartAsync(Token);

        await using var scope = host.Services.CreateAsyncScope();

        await scope.ServiceProvider.GetRequiredService<IOutboxPublisher>()
            .For(TestData.Order()).To(TestData.TopicId).EnqueueAsync(Token);

        // Act
        var result = await scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token);

        // Assert
        result.Published.Should().Be(1);
        await host.StopAsync(Token);
    }

    private IHost BuildHost(string topic, bool autoProvision, bool customSender = true)
    {
        var host = Host.CreateApplicationBuilder();

        host.Logging.ClearProviders();
        host.Services.AddSingleton<TimeProvider>(new FixedTimeProvider());
        host.Services.AddOutbox(new ConfigurationBuilder().Build(), builder =>
        {
            builder.Options.Topics = new Dictionary<Guid, string> { [TestData.TopicId] = topic };
            builder.MapAggregate<TestOrder, Guid>(x => x.Id, "order");
            builder.UseMongoDB(options =>
            {
                options.ConnectionString = _fixture.Mongo.GetConnectionString();
                options.DatabaseName = "outbox_pubsub";
            });
            builder.UseGcpPubSub(options =>
            {
                options.ProjectId = "outbox-tests";
                options.EmulatorDetection = EmulatorDetection.EmulatorOnly;
                options.AutoProvision = autoProvision;
            });
        });

        if (!customSender)
            host.Services.RemoveAll<IWolverineOutboxSender>();

        var built = host.Build();

        using var scope = built.Services.CreateScope();

        scope.ServiceProvider.GetRequiredService<IMongoClient>().DropDatabase("outbox_pubsub", Token);

        return built;
    }
}
