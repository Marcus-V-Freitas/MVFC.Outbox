using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Publishing;

namespace MVFC.Outbox.Benchmarks;

internal sealed class BenchmarkStore : IOutboxStore
{
    internal static readonly Guid TopicId = Guid.Parse("78214bd7-451a-4896-88be-08d7fcfdc32a");
    private int remaining;

    internal void Reset(int count) => remaining = count;

    public ValueTask<OutboxWriteState> StageAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken cancellationToken) =>
        ValueTask.FromResult(OutboxWriteState.Persisted);

    public ValueTask<IReadOnlyList<OutboxMessage>> ClaimAsync(DateTime nowUtc, TimeSpan leaseDuration, int count, bool retriesFirst, CancellationToken cancellationToken)
    {
        var size = Math.Min(count, remaining);
        remaining -= size;
        IReadOnlyList<OutboxMessage> messages = Enumerable.Range(0, size).Select(_ => new OutboxMessage
        {
            Id = Guid.NewGuid(), TopicId = TopicId, LeaseToken = Guid.NewGuid(),
            LeaseUntilUtc = nowUtc + leaseDuration, AggregateId = "benchmark", AggregateType = "benchmark",
            MessageType = "benchmark", Payload = "{}",
        }).ToArray();
        return ValueTask.FromResult(messages);
    }

    public ValueTask<bool> CompleteAsync(Guid id, Guid leaseToken, DateTime nowUtc, DateTime expiresAtUtc, CancellationToken cancellationToken) => ValueTask.FromResult(true);
    public ValueTask<bool> FailAsync(Guid id, Guid leaseToken, DateTime nowUtc, DateTime nextAttemptAtUtc, string errorCode, bool terminal, CancellationToken cancellationToken) => ValueTask.FromResult(true);
    public ValueTask<bool> RequeueAsync(Guid id, DateTime nowUtc, CancellationToken cancellationToken) => ValueTask.FromResult(false);
    public ValueTask<IReadOnlyList<OutboxMessage>> GetErrorsAsync(int count, CancellationToken cancellationToken) => ValueTask.FromResult<IReadOnlyList<OutboxMessage>>([]);
    public ValueTask<int> DeleteExpiredAsync(DateTime nowUtc, int count, CancellationToken cancellationToken) => ValueTask.FromResult(0);
}
