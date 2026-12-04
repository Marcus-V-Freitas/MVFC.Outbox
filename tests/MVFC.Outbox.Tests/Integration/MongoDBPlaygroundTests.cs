using System.Text.Json;
using FluentAssertions;
using Microsoft.AspNetCore.TestHost;
using MongoDB.Driver;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Handlers;
using MVFC.Outbox.Messages;
using MVFC.Outbox.MongoDB;
using MVFC.Outbox.Playground.MongoDB.Models;
using MVFC.Outbox.Tests.Support;
using Xunit;
using Sample = MVFC.Outbox.Playground.MongoDB;

namespace MVFC.Outbox.Tests.Integration;

[Collection("Infrastructure")]
public sealed class MongoDBPlaygroundTests(InfrastructureFixture fixture)
{
    private readonly InfrastructureFixture _fixture = fixture;

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(false, 1)]
    [InlineData(true, 3)]
    public async Task Should_commit_business_entities_and_four_intents_per_order_over_http(bool batch, int count)
    {
        // Arrange
        var (connection, databaseName) = Settings();

        using var factory = new PlaygroundFactory<Sample.Program>(connection, databaseName);

        using var client = factory.CreateClient();

        var requests = Enumerable.Range(0, count)
            .Select(index => new CreateOrder($"Customer {index + 1}", 123.45m)).ToArray();

        // Act
        using var response = batch
            ? await client.PostAsJsonAsync("/orders/batch", requests, Token)
            : await client.PostAsJsonAsync("/orders", requests[0], Token);

        response.EnsureSuccessStatusCode();

        // Assert
        var database = new MongoClient(connection).GetDatabase(databaseName);

        var messages = await database.GetCollection<OutboxMessage>("outbox")
            .Find(FilterDefinition<OutboxMessage>.Empty).ToListAsync(Token);

        var orders = await database.GetCollection<Order>("orders")
            .Find(FilterDefinition<Order>.Empty).ToListAsync(Token);

        var customers = await database.GetCollection<Customer>("customers")
            .Find(FilterDefinition<Customer>.Empty).ToListAsync(Token);

        var receipts = await database.GetCollection<HandledMessage>("handled_messages")
            .CountDocumentsAsync(FilterDefinition<HandledMessage>.Empty, cancellationToken: Token);

        var processed = false;

        messages.Should().HaveCount(count * 4).And.OnlyContain(message =>
            message.Status == (processed ? OutboxStatus.Processed : OutboxStatus.Pending));
        orders.Should().HaveCount(count).And.OnlyContain(order =>
            order.Processed == processed && order.ProcessingCount == (processed ? 1 : 0));
        customers.Should().HaveCount(count).And.OnlyContain(customer => customer.Name.StartsWith("Customer "));
        customers.Select(customer => customer.Id).Should().BeEquivalentTo(orders.Select(order => order.CustomerId));
        receipts.Should().Be(processed ? count : 0);

        foreach (var orderMessages in messages.Where(message => message.AggregateType == "order").GroupBy(message => message.AggregateId))
        {
            orderMessages.Should().HaveCount(3);
            orderMessages.Count(message => message.DestinationKind == OutboxDestinationKind.Transport).Should().Be(2);
            orderMessages.Select(message => message.Id).Distinct().Should().HaveCount(3);
            orderMessages.Select(message => message.Payload).Distinct().Should().ContainSingle();
            orderMessages.Select(message => message.EventType).Should().BeEquivalentTo(
            [
                Guid.Parse("78214bd7-451a-4896-88be-08d7fcfdc32a"),
                Guid.Parse("3b914e8e-e144-4f70-a520-e7d30dbe5bca"),
                Guid.Parse("a6d21ecc-9cd9-4486-8174-e7f3cae7acb8")
            ]);
        }
        messages.Count(message => message.AggregateType == "order").Should().Be(count * 3);
        messages.Where(message => message.AggregateType == "customer").Should().HaveCount(count)
            .And.OnlyContain(message => message.EventType == Guid.Parse("cba725ac-b030-44f0-943a-0500131d3344"));
    }

    [Fact]
    public async Task Should_process_a_producers_committed_work_in_another_host_and_ignore_redelivery()
    {
        // Arrange
        var (connection, databaseName) = Settings();

        using var producer = new PlaygroundFactory<Sample.Program>(connection, databaseName);

        using var producerClient = producer.CreateClient();

        using var response = await producerClient.PostAsJsonAsync("/orders", new CreateOrder("Customer 1", 123.45m), Token);

        response.EnsureSuccessStatusCode();

        // Act
        using var consumer = new PlaygroundFactory<Sample.Program>(connection, databaseName, "ConsumerProducer");

        using var consumerClient = consumer.CreateClient();

        using var stopping = CancellationTokenSource.CreateLinkedTokenSource(Token);

        stopping.CancelAfter(TimeSpan.FromSeconds(40));

        while (!stopping.Token.IsCancellationRequested)
        {
            var pendingMessages = await consumerClient.GetFromJsonAsync<OutboxMessage[]>("/outbox", stopping.Token);

            if (pendingMessages!.All(message => message.Status == OutboxStatus.Processed))
                break;

            await Task.Delay(50, stopping.Token);
        }

        stopping.Token.ThrowIfCancellationRequested();

        // Assert
        var database = new MongoClient(connection).GetDatabase(databaseName);

        var messages = await database.GetCollection<OutboxMessage>("outbox")
            .Find(FilterDefinition<OutboxMessage>.Empty).ToListAsync(Token);

        var orders = await database.GetCollection<Order>("orders")
            .Find(FilterDefinition<Order>.Empty).ToListAsync(Token);

        var customers = await database.GetCollection<Customer>("customers")
            .Find(FilterDefinition<Customer>.Empty).ToListAsync(Token);

        var receipts = await database.GetCollection<HandledMessage>("handled_messages")
            .CountDocumentsAsync(FilterDefinition<HandledMessage>.Empty, cancellationToken: Token);

        messages.Should().HaveCount(4).And.OnlyContain(message => message.Status == OutboxStatus.Processed);
        customers.Should().ContainSingle();
        receipts.Should().Be(1);

        var message = messages.Single(message => message.DestinationKind == OutboxDestinationKind.Handler);

        var order = JsonSerializer.Deserialize<Order>(message.Payload, JsonSerializerOptions.Web)!;

        var context = new OutboxHandlerContext<Order>(
            message.Id, message.EventType, message.AggregateId, message.AggregateType, 2, order);

        var handler = new Sample.ProcessOrderHandler(new MongoClient(connection), new MongoOutboxOptions
        {
            ConnectionString = connection,
            DatabaseName = databaseName
        });

        await handler.HandleAsync(context, Token);

        var persisted = await database.GetCollection<Order>("orders")
            .Find(existing => existing.Id == order.Id).SingleAsync(Token);

        persisted.ProcessingCount.Should().Be(1);
        orders.Should().ContainSingle().Which.Processed.Should().BeTrue();

        var observed = await producerClient.GetFromJsonAsync<Order[]>("/orders", Token);

        observed.Should().ContainSingle().Which.ProcessingCount.Should().Be(1);
    }

    [Fact]
    public async Task Should_publish_an_independent_customer_and_expose_health_and_api_documentation()
    {
        // Arrange
        var (connection, databaseName) = Settings();

        using var factory = new PlaygroundFactory<Sample.Program>(connection, databaseName);

        using var client = factory.CreateClient();

        // Act
        using var response = await client.PostAsJsonAsync("/customers", new CreateCustomer("Alice"), Token);

        var customer = await response.Content.ReadFromJsonAsync<Customer>(Token);

        var messages = await client.GetFromJsonAsync<OutboxMessage[]>("/outbox", Token);

        // Assert
        response.StatusCode.Should().Be(System.Net.HttpStatusCode.Created);
        customer!.Name.Should().Be("Alice");
        messages.Should().ContainSingle().Which.AggregateId.Should().Be(customer.Id.ToString());
        messages![0].EventType.Should().Be(Guid.Parse("cba725ac-b030-44f0-943a-0500131d3344"));
        messages[0].Status.Should().Be(OutboxStatus.Pending);
        (await client.GetAsync("/health/ready", Token)).EnsureSuccessStatusCode();
        (await client.GetAsync("/openapi/v1.json", Token)).EnsureSuccessStatusCode();
        (await client.GetAsync("/scalar/v1", Token)).EnsureSuccessStatusCode();
    }

    /// <summary>Verifies that even when order intents fit, a rejected customer intent rolls back all previously staged intents.</summary>
    [Theory]
    [InlineData("/orders")]
    [InlineData("/orders/batch")]
    [InlineData("/customers")]
    public async Task Should_rollback_entities_and_intents_when_a_payload_is_rejected(string endpoint)
    {
        // Arrange
        var (connection, databaseName) = Settings();

        using var factory = new PlaygroundFactory<Sample.Program>(connection, databaseName);

        using var failing = factory.WithWebHostBuilder(host => host.ConfigureTestServices(services =>
        {
            var options = (OutboxOptions)services.Single(service => service.ServiceType == typeof(OutboxOptions)).ImplementationInstance!;

            options.MaximumPayloadBytes = 256;
        }));

        using var client = failing.CreateClient();

        var name = new string('a', 1000);

        var request = new CreateOrder(name, 123.45m);

        object body = endpoint switch
        {
            "/orders/batch" => new[] { request },
            "/customers" => new CreateCustomer(name),
            _ => request
        };

        // Act
        using var response = await client.PostAsJsonAsync(endpoint, body, Token);

        // Assert
        response.StatusCode.Should().Be(System.Net.HttpStatusCode.InternalServerError);
        (await client.GetFromJsonAsync<Order[]>("/orders", Token)).Should().BeEmpty();
        (await client.GetFromJsonAsync<OutboxMessage[]>("/outbox", Token)).Should().BeEmpty();

        var database = new MongoClient(connection).GetDatabase(databaseName);

        (await database.GetCollection<Customer>("customers").CountDocumentsAsync(_ => true, cancellationToken: Token)).Should().Be(0);
    }

    private (string Connection, string Database) Settings()
    {
        var database = "mongodb_playground_" + Guid.NewGuid().ToString("N");

        return (_fixture.Mongo.GetConnectionString(), database);
    }
}
