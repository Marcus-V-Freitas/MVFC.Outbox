using MVFC.Outbox.Messages;
using MVFC.Outbox.Transport;

namespace MVFC.Outbox.Tests.Support;

public sealed class DisposalFailingTransport : IOutboxTransport, IAsyncDisposable
{
    public ValueTask PublishAsync(OutboxMessage message, string topic, CancellationToken cancellationToken) => ValueTask.CompletedTask;

    public ValueTask DisposeAsync() => ValueTask.FromException(new IOException("execution scope disposal failed"));
}
