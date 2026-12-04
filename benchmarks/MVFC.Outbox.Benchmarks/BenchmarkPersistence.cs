using System.Collections.Concurrent;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Publishing;

namespace MVFC.Outbox.Benchmarks;

internal sealed class BenchmarkPersistence : IOutboxExecutionPersistence
{
    internal static readonly Guid TopicId = Guid.Parse("78214bd7-451a-4896-88be-08d7fcfdc32a");

    private int remaining;

    private readonly ConcurrentDictionary<Guid, OutboxMessage> _messages = new ConcurrentDictionary<Guid, OutboxMessage>();

    internal void Reset(int count)
    {
        remaining = count;
        _messages.Clear();
    }

    public ValueTask<OutboxWriteState> StageAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken cancellationToken) =>
        ValueTask.FromResult(OutboxWriteState.Persisted);

    public ValueTask<IReadOnlyList<OutboxMessage>> ClaimAsync(DateTime nowUtc, TimeSpan leaseDuration, int count, bool retriesFirst, CancellationToken cancellationToken)
    {
        var size = Math.Min(count, remaining);

        remaining -= size;

        IReadOnlyList<OutboxMessage> messages = Enumerable.Range(0, size).Select(_ => new OutboxMessage
        {
            Id = Guid.NewGuid(),
            EventType = TopicId,
            LeaseToken = Guid.NewGuid(),
            ClaimedAtUtc = nowUtc,
            LeaseUntilUtc = nowUtc + leaseDuration,
            AggregateId = "benchmark",
            AggregateType = "benchmark",
            MessageType = "benchmark",
            Payload = "{}",
        }).ToArray();

        foreach (var message in messages)
            _messages[message.Id] = message;

        return ValueTask.FromResult(messages);
    }

    public ValueTask<bool> RenewAsync(Guid id, Guid leaseToken, DateTime nowUtc, TimeSpan leaseDuration, CancellationToken cancellationToken) =>
        ValueTask.FromResult(true);

    public ValueTask<OutboxMessage?> ReadExecutionAsync(Guid id, CancellationToken cancellationToken) =>
        ValueTask.FromResult(_messages.GetValueOrDefault(id));

    public ValueTask<bool> CompleteAsync(Guid id, Guid leaseToken, DateTime nowUtc, DateTime expiresAtUtc, CancellationToken cancellationToken) => ValueTask.FromResult(true);

    public ValueTask<bool> FailAsync(Guid id, Guid leaseToken, DateTime nowUtc, DateTime nextAttemptAtUtc, string errorCode, bool terminal, CancellationToken cancellationToken) => ValueTask.FromResult(true);

    public ValueTask<bool> RequeueAsync(Guid id, DateTime nowUtc, CancellationToken cancellationToken) => ValueTask.FromResult(false);

    public ValueTask<IReadOnlyList<OutboxMessage>> GetErrorsAsync(int count, CancellationToken cancellationToken) => ValueTask.FromResult<IReadOnlyList<OutboxMessage>>([]);

    public ValueTask<int> DeleteExpiredAsync(DateTime nowUtc, int count, CancellationToken cancellationToken) => ValueTask.FromResult(0);
}
