using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Testing;
using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.Playground.Subscriber.Models;
using MVFC.Outbox.Tests.Support.Models;
using Xunit;
using EntryPoint = MVFC.Outbox.Playground.AppHost.Program;

namespace MVFC.Outbox.Tests.Integration;

[Collection("Infrastructure")]
public sealed class AppHostPlaygroundTests
{
    private static readonly string[] _sourceArray = ["mongo-worker", "mongoef-worker", "postgres-worker", "pubsub-subscriber"];

    [Fact]
    public async Task Should_connect_three_producers_and_workers_to_databases_and_pubsub()
    {
        // Arrange
        var builder = await DistributedApplicationTestingBuilder.CreateAsync<EntryPoint>(
            ["--environment=Development"], TestContext.Current.CancellationToken);

        // Act
        await using var app = await builder.BuildAsync(TestContext.Current.CancellationToken);

        var model = app.Services.GetRequiredService<DistributedApplicationModel>();

        // Assert
        model.Resources.Select(resource => resource.Name).Should().Contain(
        [
            "mongo", "postgres", "application", "pubsub", "pubsub-ui", "pubsub-subscriber",
            "mongo-api", "mongo-worker", "mongoef-api", "mongoef-worker", "postgres-api", "postgres-worker"
        ]);

        foreach (var resource in model.Resources.OfType<IResourceWithEnvironment>().Where(resource => resource.Name.EndsWith("-api", StringComparison.Ordinal)))
        {
            var configuration = await ExecutionConfigurationBuilder.Create(resource)
                .WithEnvironmentVariablesConfig()
                .BuildAsync(new DistributedApplicationExecutionContext(new DistributedApplicationExecutionContextOptions(DistributedApplicationOperation.Publish) { Services = app.Services }), cancellationToken: TestContext.Current.CancellationToken);

            var environment = configuration.EnvironmentVariables.ToDictionary(pair => pair.Key, pair => pair.Value);

            environment["Outbox__Mode"].Should().Be("ProducerOnly");
        }

        foreach (var resource in model.Resources.OfType<IResourceWithEnvironment>().Where(resource => resource.Name.EndsWith("-worker", StringComparison.Ordinal)))
        {
            var configuration = await ExecutionConfigurationBuilder.Create(resource)
                .WithEnvironmentVariablesConfig()
                .BuildAsync(new DistributedApplicationExecutionContext(new DistributedApplicationExecutionContextOptions(DistributedApplicationOperation.Publish) { Services = app.Services }), cancellationToken: TestContext.Current.CancellationToken);

            var environment = configuration.EnvironmentVariables.ToDictionary(pair => pair.Key, pair => pair.Value);

            environment["Outbox__Mode"].Should().Be("ConsumerProducer");
        }
    }

    /// <summary>Keeps integration runs isolated from persistent playground volumes and asserts both worker effect and broker push delivery.</summary>
    [Fact]
    public async Task Should_deliver_messages_and_process_orders_with_the_complete_aspire_environment()
    {
        // Arrange
        var token = TestContext.Current.CancellationToken;

        var builder = await DistributedApplicationTestingBuilder.CreateAsync<EntryPoint>(token);

        foreach (var resource in builder.Resources)
        {
            foreach (var volume in resource.Annotations.OfType<ContainerMountAnnotation>()
                .Where(mount => mount.Type == ContainerMountType.Volume).ToArray())
            {
                resource.Annotations.Remove(volume);
            }
        }

        using var stopping = CancellationTokenSource.CreateLinkedTokenSource(token);

        stopping.CancelAfter(TimeSpan.FromMinutes(2));

        await using var app = await builder.BuildAsync(stopping.Token);

        // Act
        await app.StartAsync(stopping.Token);
        await Task.WhenAll(_sourceArray.Select(name => app.ResourceNotifications.WaitForResourceHealthyAsync(name, stopping.Token)));

        foreach (var name in new[] { "mongo-api", "mongoef-api", "postgres-api" })
        {
            using var client = app.CreateHttpClient(name, "http");

            using var response = await client.PostAsJsonAsync("/orders",
                new
                {
                    CustomerName = "Aspire Customer",
                    Total = 123.45m
                }, stopping.Token);

            response.EnsureSuccessStatusCode();

            var created = await response.Content.ReadFromJsonAsync<ObservedOrder>(stopping.Token);

            // Assert
            while (!stopping.Token.IsCancellationRequested)
            {
                var orders = await client.GetFromJsonAsync<ObservedOrder[]>("/orders", stopping.Token);

                if (orders!.Single(order => order.Id == created!.Id).ProcessingCount == 1)
                    break;

                await Task.Delay(100, stopping.Token);
            }

            stopping.Token.ThrowIfCancellationRequested();

            using var subscriber = app.CreateHttpClient("pubsub-subscriber");

            while (!stopping.Token.IsCancellationRequested)
            {
                var deliveries = await subscriber.GetFromJsonAsync<Delivery[]>("/messages", stopping.Token);

                var subscriptions = deliveries!.Where(delivery => delivery.Payload.Contains(created!.Id.ToString()))
                    .Select(delivery => delivery.Subscription).ToArray();

                if (subscriptions.Any(subscription => subscription.EndsWith("/orders-created-observer", StringComparison.Ordinal)) &&
                    subscriptions.Any(subscription => subscription.EndsWith("/orders-audited-observer", StringComparison.Ordinal)))
                    break;

                await Task.Delay(100, stopping.Token);
            }

            stopping.Token.ThrowIfCancellationRequested();
        }
    }
}
