using System.Data;
using Microsoft.EntityFrameworkCore;
using MVFC.Outbox.Handlers;
using MVFC.Outbox.Playground.PostgreSql.Models;

namespace MVFC.Outbox.Playground.PostgreSql;

/// <summary>The business effect and the receipt are committed together so a redelivery does not repeat the effect.</summary>
public sealed class ProcessOrderHandler(ApplicationDbContext database) : IOutboxHandler<Order>
{
    private readonly ApplicationDbContext _database = database;

    public async ValueTask HandleAsync(OutboxHandlerContext<Order> context, CancellationToken cancellationToken)
    {
        await using var transaction = await _database.Database.BeginTransactionAsync(
            IsolationLevel.RepeatableRead, cancellationToken);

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
