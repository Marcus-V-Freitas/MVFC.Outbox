using MongoDB.Driver;
using MVFC.Outbox.Messages;

namespace MVFC.Outbox.Playground.MongoDB.Endpoints;

public static class OutboxEndpoints
{
    public static WebApplication MapOutboxEndpoints(this WebApplication app)
    {
        var databaseName = app.Configuration.GetValue<string>("Outbox:Database")!;

        app.MapGet("/outbox", async (IMongoClient client, CancellationToken cancellationToken) =>
            await client.GetDatabase(databaseName).GetCollection<OutboxMessage>("outbox").Find(_ => true).ToListAsync(cancellationToken));

        return app;
    }
}
