using MongoDB.Driver;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.MongoDB;
using MVFC.Outbox.Playground.MongoDB.Models;
using MVFC.Outbox.Publishing;

namespace MVFC.Outbox.Playground.MongoDB.Endpoints;

public static class CustomerEndpoints
{
    /// <summary>Maps customer endpoints publishing a separate entity to a single topic.</summary>
    public static WebApplication MapCustomerEndpoints(this WebApplication app)
    {
        var databaseName = app.Configuration.GetValue<string>("Outbox:Database")!;

        var customersRegistered = Guid.Parse("cba725ac-b030-44f0-943a-0500131d3344");

        app.MapPost("/customers", async (
            CreateCustomer request,
            IMongoClient client,
            MongoOutboxSession outboxSession,
            IOutboxPublisher publisher,
            CancellationToken cancellationToken) =>
        {
            var customer = new Customer { Id = Guid.NewGuid(), Name = request.Name };

            var database = client.GetDatabase(databaseName);

            using var transaction = await client.StartSessionAsync(cancellationToken: cancellationToken);

            transaction.StartTransaction();
            outboxSession.Enlist(transaction);
            await database.GetCollection<Customer>("customers")
                .InsertOneAsync(transaction, customer, cancellationToken: cancellationToken);
            await publisher.For(customer).To(customersRegistered).EnqueueAsync(cancellationToken);
            await transaction.CommitTransactionAsync(cancellationToken);

            return Results.Created($"/customers/{customer.Id}", customer);
        });

        return app;
    }
}
