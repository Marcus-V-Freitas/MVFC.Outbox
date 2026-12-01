using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Publishing;

namespace MVFC.Outbox.Tests.Support;

public sealed class ProducerPersistence : IOutboxPersistence
{
    public List<OutboxMessage> Messages { get; } = [];

    public ValueTask<OutboxWriteState> StageAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Messages.AddRange(messages);

        return ValueTask.FromResult(OutboxWriteState.Persisted);
    }

    public ValueTask<IReadOnlyList<OutboxMessage>> ClaimAsync(DateTime nowUtc, TimeSpan leaseDuration, int count, bool retriesFirst, CancellationToken cancellationToken) =>
        throw new NotSupportedException();

    public ValueTask<bool> CompleteAsync(Guid id, Guid leaseToken, DateTime nowUtc, DateTime expiresAtUtc, CancellationToken cancellationToken) =>
        throw new NotSupportedException();

    public ValueTask<bool> FailAsync(Guid id, Guid leaseToken, DateTime nowUtc, DateTime nextAttemptAtUtc, string errorCode, bool terminal, CancellationToken cancellationToken) =>
        throw new NotSupportedException();

    public ValueTask<bool> RequeueAsync(Guid id, DateTime nowUtc, CancellationToken cancellationToken) => throw new NotSupportedException();

    public ValueTask<IReadOnlyList<OutboxMessage>> GetErrorsAsync(int count, CancellationToken cancellationToken) => throw new NotSupportedException();

    public ValueTask<int> DeleteExpiredAsync(DateTime nowUtc, int count, CancellationToken cancellationToken) => throw new NotSupportedException();
}
