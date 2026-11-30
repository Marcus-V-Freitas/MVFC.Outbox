namespace MVFC.Outbox.Handlers;

/// <summary>Executes committed work. Implementations must tolerate repeated delivery of MessageId.</summary>
public interface IOutboxHandler<TMessage>
{
    ValueTask HandleAsync(OutboxHandlerContext<TMessage> context, CancellationToken cancellationToken);
}
