using MVFC.Outbox.Aggregates;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Mappings;
using MVFC.Outbox.Persistence;

namespace MVFC.Outbox.Publishing;

public sealed class OutboxPublisher(
    IOutboxPersistence persistence, AggregateRegistry aggregates, OutboxOptions options, TimeProvider timeProvider)
    : IOutboxPublisher
{
    private readonly IOutboxPersistence _persistence = persistence;

    private readonly OutboxMessageMapper _mapper = new OutboxMessageMapper(aggregates, options);

    private readonly PublicationPreparer _preparer = new PublicationPreparer(options, timeProvider);

    public async ValueTask<OutboxReceipt> EnqueueAsync(OutboxEnqueueRequest request, CancellationToken cancellationToken = default)
    {
        var context = _preparer.Prepare(request, cancellationToken);

        var messages = _mapper.Map(context);

        var state = await _persistence.StageAsync(messages, cancellationToken).ConfigureAwait(false);

        var counter = state == OutboxWriteState.Persisted ? OutboxTelemetry.Enqueued : OutboxTelemetry.Staged;

        counter.Add(messages.Count, new KeyValuePair<string, object?>("provider", _persistence.GetType().Name));

        return new OutboxReceipt([.. messages.Select(x => x.Id)], state);
    }
}
