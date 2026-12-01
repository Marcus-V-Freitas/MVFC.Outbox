namespace MVFC.Outbox.Persistence;

/// <summary>Optional, approximate shared-persistence snapshots. Excludes leased, deferred, processed and terminal messages.</summary>
public interface IOutboxBacklogReader
{
    ValueTask<OutboxBacklogSnapshot> ReadBacklogAsync(DateTime nowUtc, CancellationToken cancellationToken);
}
