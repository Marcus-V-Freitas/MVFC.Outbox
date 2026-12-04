using MVFC.Outbox.Configuration;
using MVFC.Outbox.Persistence;

namespace MVFC.Outbox.Processing.Workers;

/// <summary>Deletes bounded batches while preserving the provider's retention rules.</summary>
internal sealed class OutboxCleanup(OutboxOptions options, TimeProvider clock)
{
    private readonly OutboxOptions _options = options;

    private readonly TimeProvider _clock = clock;

    internal async Task RunAsync(IOutboxExecutionPersistence persistence, CancellationToken token)
    {
        var batches = persistence.SupportsCleanupBatching ? _options.CleanupBatchesPerCycle : 1;

        for (var batch = 0; batch < batches; batch++)
        {
            token.ThrowIfCancellationRequested();

            if (await persistence.DeleteExpiredAsync(_clock.GetUtcNow().UtcDateTime,
                _options.CleanupBatchSize, token).ConfigureAwait(false) < _options.CleanupBatchSize)
            {
                break;
            }
        }
    }
}
