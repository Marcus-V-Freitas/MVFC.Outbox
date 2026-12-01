using MVFC.Outbox.Messages;
using MVFC.Outbox.Transport;

namespace MVFC.Outbox.Benchmarks;

internal sealed class BenchmarkTransport : IOutboxTransport
{
    public async ValueTask PublishAsync(OutboxMessage message, string topic, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await Task.Yield();
    }
}
