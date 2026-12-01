using MongoDB.Driver;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.MongoDB;
using MVFC.Outbox.Playground.MongoDB.Models;
using MVFC.Outbox.Publishing;

namespace MVFC.Outbox.Playground.MongoDB.Endpoints;

public static class OrderEndpoints
{
    /// <summary>Maps single and batch order endpoints publishing orders to two topics plus a handler and customers to another topic within the same MongoDB transaction.</summary>
    public static WebApplication MapOrderEndpoints(this WebApplication app)
    {
        var databaseName = app.Configuration.GetValue<string>("Outbox:Database")!;

        var ordersCreated = Guid.Parse("78214bd7-451a-4896-88be-08d7fcfdc32a");

        var ordersAudited = Guid.Parse("3b914e8e-e144-4f70-a520-e7d30dbe5bca");

        var customersRegistered = Guid.Parse("cba725ac-b030-44f0-943a-0500131d3344");

        var processOrder = Guid.Parse("a6d21ecc-9cd9-4486-8174-e7f3cae7acb8");

        app.MapPost("/orders", async (
            CreateOrder request,
            IMongoClient client,
            MongoOutboxSession outboxSession,
            IOutboxPublisher publisher,
            CancellationToken cancellationToken) =>
        {
            var customer = new Customer { Id = Guid.NewGuid(), Name = request.CustomerName };

            var order = new Order { Id = Guid.NewGuid(), CustomerId = customer.Id, Total = request.Total };

            var database = client.GetDatabase(databaseName);

            using var transaction = await client.StartSessionAsync(cancellationToken: cancellationToken);

            transaction.StartTransaction();
            outboxSession.Enlist(transaction);
            await database.GetCollection<Customer>("customers")
                .InsertOneAsync(transaction, customer, cancellationToken: cancellationToken);
            await database.GetCollection<Order>("orders")
                .InsertOneAsync(transaction, order, cancellationToken: cancellationToken);
            await publisher.For(order).To(ordersCreated).EnqueueAsync(cancellationToken);
            await publisher.For(order).To(ordersAudited).EnqueueAsync(cancellationToken);
            await publisher.For(order).ToHandler(processOrder).EnqueueAsync(cancellationToken);
            await publisher.For(customer).To(customersRegistered).EnqueueAsync(cancellationToken);
            await transaction.CommitTransactionAsync(cancellationToken);

            return Results.Created($"/orders/{order.Id}", order);
        });

        app.MapPost("/orders/batch", async (
            CreateOrder[] requests,
            IMongoClient client,
            MongoOutboxSession outboxSession,
            IOutboxPublisher publisher,
            CancellationToken cancellationToken) =>
        {
            var customers = requests
                .Select(request => new Customer { Id = Guid.NewGuid(), Name = request.CustomerName })
                .ToArray();

            var orders = requests.Select((request, index) => new Order
            {
                Id = Guid.NewGuid(),
                CustomerId = customers[index].Id,
                Total = request.Total
            }).ToArray();

            var database = client.GetDatabase(databaseName);

            using var transaction = await client.StartSessionAsync(cancellationToken: cancellationToken);

            transaction.StartTransaction();
            outboxSession.Enlist(transaction);
            await database.GetCollection<Customer>("customers")
                .InsertManyAsync(transaction, customers, cancellationToken: cancellationToken);
            await database.GetCollection<Order>("orders")
                .InsertManyAsync(transaction, orders, cancellationToken: cancellationToken);
            await publisher.ForEach(orders).To(ordersCreated).EnqueueAsync(cancellationToken);
            await publisher.ForEach(orders).To(ordersAudited).EnqueueAsync(cancellationToken);
            await publisher.ForEach(orders).ToHandler(processOrder).EnqueueAsync(cancellationToken);
            await publisher.ForEach(customers).To(customersRegistered).EnqueueAsync(cancellationToken);
            await transaction.CommitTransactionAsync(cancellationToken);

            return Results.Ok(orders);
        });

        app.MapGet("/orders", async (IMongoClient client, CancellationToken cancellationToken) =>
            await client.GetDatabase(databaseName).GetCollection<Order>("orders").Find(_ => true).ToListAsync(cancellationToken));

        return app;
    }
}
