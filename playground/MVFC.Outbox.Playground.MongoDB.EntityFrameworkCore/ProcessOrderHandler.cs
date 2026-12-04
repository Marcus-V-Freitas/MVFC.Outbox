using Microsoft.EntityFrameworkCore;
using MVFC.Outbox.Handlers;
using MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore.Models;

namespace MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore;

public sealed class ProcessOrderHandler(ApplicationDbContext database) : IOutboxHandler<Order>
{
    private readonly ApplicationDbContext _database = database;

    public async ValueTask HandleAsync(OutboxHandlerContext<Order> context, CancellationToken cancellationToken)
    {
        await using var transaction = await _database.Database.BeginTransactionAsync(
            cancellationToken);

        if (await _database.HandledMessages.AnyAsync(
            message => message.Id == context.MessageId, cancellationToken))
        {
            return;
        }

        var order = await _database.Orders.SingleAsync(
            order => order.Id == context.Message.Id, cancellationToken);

        order.Processed = true;
        order.ProcessingCount++;

        _database.HandledMessages.Add(new HandledMessage { Id = context.MessageId });
        await _database.SaveChangesAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
    }
}
