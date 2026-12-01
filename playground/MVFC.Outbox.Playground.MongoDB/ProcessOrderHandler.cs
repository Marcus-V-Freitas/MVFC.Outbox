using MongoDB.Driver;
using MVFC.Outbox.Handlers;
using MVFC.Outbox.MongoDB;
using MVFC.Outbox.Playground.MongoDB.Models;

namespace MVFC.Outbox.Playground.MongoDB;

/// <summary>The business effect and the receipt are committed together so a redelivery does not repeat the effect.</summary>
public sealed class ProcessOrderHandler(IMongoClient client, MongoOutboxOptions options) : IOutboxHandler<Order>
{
    public async ValueTask HandleAsync(OutboxHandlerContext<Order> context, CancellationToken cancellationToken)
    {
        var database = client.GetDatabase(options.DatabaseName);

        using var session = await client.StartSessionAsync(cancellationToken: cancellationToken);

        session.StartTransaction();

        var receipts = database.GetCollection<HandledMessage>("handled_messages");

        if (await receipts.Find(session, message => message.Id == context.MessageId).AnyAsync(cancellationToken))
        {
            return;
        }

        var orders = database.GetCollection<Order>("orders");

        var order = await orders.Find(session, order => order.Id == context.Message.Id).SingleAsync(cancellationToken);

        order.Processed = true;
        order.ProcessingCount++;

        await orders.ReplaceOneAsync(session, existing => existing.Id == order.Id, order,
            cancellationToken: cancellationToken);
        await receipts.InsertOneAsync(session, new HandledMessage { Id = context.MessageId },
            cancellationToken: cancellationToken);
        await session.CommitTransactionAsync(cancellationToken);
    }
}
