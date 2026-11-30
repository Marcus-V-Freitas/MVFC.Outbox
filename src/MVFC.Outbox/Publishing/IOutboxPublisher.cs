namespace MVFC.Outbox.Publishing;

public interface IOutboxPublisher
{
    ValueTask<OutboxReceipt> EnqueueAsync(OutboxEnqueueRequest request, CancellationToken cancellationToken = default);
}
