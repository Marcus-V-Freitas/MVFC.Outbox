using MVFC.Outbox.Extensions;
using MVFC.Outbox.Playground.PostgreSql.Models;
using MVFC.Outbox.Publishing;

namespace MVFC.Outbox.Playground.PostgreSql.Endpoints;

public static class CustomerEndpoints
{
    /// <summary>Maps customer endpoints publishing a separate entity to a single topic.</summary>
    public static WebApplication MapCustomerEndpoints(this WebApplication app)
    {
        var customersRegistered = Guid.Parse("cba725ac-b030-44f0-943a-0500131d3344");

        app.MapPost("/customers", async (
            CreateCustomer request,
            ApplicationDbContext database,
            IOutboxPublisher publisher,
            CancellationToken cancellationToken) =>
        {
            var customer = new Customer { Id = Guid.NewGuid(), Name = request.Name };

            await using (var transaction = await database.Database.BeginTransactionAsync(cancellationToken))
            {
                database.Customers.Add(customer);
                await publisher.For(customer).To(customersRegistered).EnqueueAsync(cancellationToken);
                await database.SaveChangesAsync(cancellationToken);
                await transaction.CommitAsync(cancellationToken);
            }

            return Results.Created($"/customers/{customer.Id}", customer);
        });

        return app;
    }
}
