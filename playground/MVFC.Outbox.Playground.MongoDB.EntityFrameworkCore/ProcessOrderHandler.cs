using Microsoft.EntityFrameworkCore;
using MVFC.Outbox.Handlers;
using MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore.Models;

namespace MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore;

public sealed class ProcessOrderHandler(ApplicationDbContext database) : IOutboxHandler<Order>
{
    public async ValueTask HandleAsync(OutboxHandlerContext<Order> context, CancellationToken cancellationToken)
    {
        await using var transaction = await database.Database.BeginTransactionAsync(
            cancellationToken);

        if (await database.HandledMessages.AnyAsync(
            message => message.Id == context.MessageId, cancellationToken))
        {
            return;
        }

        var order = await database.Orders.SingleAsync(
            order => order.Id == context.Message.Id, cancellationToken);

        order.Processed = true;
        order.ProcessingCount++;

        database.HandledMessages.Add(new HandledMessage { Id = context.MessageId });
        await database.SaveChangesAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
    }
}
