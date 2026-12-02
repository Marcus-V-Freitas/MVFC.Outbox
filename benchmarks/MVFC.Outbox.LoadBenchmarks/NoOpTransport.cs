using MVFC.Outbox.Messages;
using MVFC.Outbox.Transport;

namespace MVFC.Outbox.LoadBenchmarks;

/// <summary>Diagnostic control only: removes broker work without changing persistence or confirmation.</summary>
internal sealed class NoOpTransport : IOutboxTransport
{
    public ValueTask PublishAsync(OutboxMessage message, string topic, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        return ValueTask.CompletedTask;
    }
}
