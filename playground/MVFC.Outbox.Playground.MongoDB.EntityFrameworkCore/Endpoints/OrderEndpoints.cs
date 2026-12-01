using Microsoft.EntityFrameworkCore;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore.Models;
using MVFC.Outbox.Publishing;

namespace MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore.Endpoints;

public static class OrderEndpoints
{
    /// <summary>Maps single and batch order endpoints committing all entities and Outbox intents in the same EF Core MongoDB transaction.</summary>
    public static WebApplication MapOrderEndpoints(this WebApplication app)
    {
        var ordersCreated = Guid.Parse("78214bd7-451a-4896-88be-08d7fcfdc32a");

        var ordersAudited = Guid.Parse("3b914e8e-e144-4f70-a520-e7d30dbe5bca");

        var customersRegistered = Guid.Parse("cba725ac-b030-44f0-943a-0500131d3344");

        var processOrder = Guid.Parse("a6d21ecc-9cd9-4486-8174-e7f3cae7acb8");

        app.MapPost("/orders", async (
            CreateOrder request,
            ApplicationDbContext database,
            IOutboxPublisher publisher,
            CancellationToken cancellationToken) =>
        {
            var customer = new Customer { Id = Guid.NewGuid(), Name = request.CustomerName };

            var order = new Order { Id = Guid.NewGuid(), CustomerId = customer.Id, Total = request.Total };

            await using (var transaction = await database.Database.BeginTransactionAsync(cancellationToken))
            {
                database.Customers.Add(customer);
                database.Orders.Add(order);
                await publisher.For(order).To(ordersCreated).EnqueueAsync(cancellationToken);
                await publisher.For(order).To(ordersAudited).EnqueueAsync(cancellationToken);
                await publisher.For(order).ToHandler(processOrder).EnqueueAsync(cancellationToken);
                await publisher.For(customer).To(customersRegistered).EnqueueAsync(cancellationToken);
                await database.SaveChangesAsync(cancellationToken);
                await transaction.CommitAsync(cancellationToken);
            }

            return Results.Created($"/orders/{order.Id}", order);
        });

        app.MapPost("/orders/batch", async (
            CreateOrder[] requests,
            ApplicationDbContext database,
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

            await using (var transaction = await database.Database.BeginTransactionAsync(cancellationToken))
            {
                database.Customers.AddRange(customers);
                database.Orders.AddRange(orders);
                await publisher.ForEach(orders).To(ordersCreated).EnqueueAsync(cancellationToken);
                await publisher.ForEach(orders).To(ordersAudited).EnqueueAsync(cancellationToken);
                await publisher.ForEach(orders).ToHandler(processOrder).EnqueueAsync(cancellationToken);
                await publisher.ForEach(customers).To(customersRegistered).EnqueueAsync(cancellationToken);
                await database.SaveChangesAsync(cancellationToken);
                await transaction.CommitAsync(cancellationToken);
            }

            return Results.Ok(orders);
        });

        app.MapGet("/orders", async (ApplicationDbContext database, CancellationToken cancellationToken) =>
            await database.Orders.AsNoTracking().ToListAsync(cancellationToken));

        return app;
    }
}
