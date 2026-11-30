using MVFC.Outbox.Messages;

namespace MVFC.Outbox.Transport;

public interface IOutboxTransport
{
    /// <summary>Returns only after the broker accepts the publication; failure must throw.</summary>
    ValueTask PublishAsync(OutboxMessage message, string topic, CancellationToken cancellationToken);
}
