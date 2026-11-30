using MVFC.Outbox.Configuration;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace MVFC.Outbox.Processing;

public sealed class OutboxWorker(
    IServiceScopeFactory scopes, OutboxOptions options, TimeProvider clock, ILogger<OutboxWorker> logger)
    : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var freshBatches = 0;
        var nextCleanup = clock.GetUtcNow();

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var scope = scopes.CreateAsyncScope();
                await using var scopeDisposal = scope.ConfigureAwait(false);
                var retriesFirst = ++freshBatches > options.FreshBatchesBeforeRetry;

                if (retriesFirst)
                    freshBatches = 0;

                await scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(retriesFirst, stoppingToken).ConfigureAwait(false);

                if (clock.GetUtcNow() >= nextCleanup)
                {
                    await scope.ServiceProvider.GetRequiredService<IOutboxStore>().DeleteExpiredAsync(clock.GetUtcNow().UtcDateTime, options.CleanupBatchSize, stoppingToken).ConfigureAwait(false);
                    nextCleanup = clock.GetUtcNow() + options.CleanupInterval;
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                OutboxLog.CycleFailed(logger, exception);
            }

            try
            {
                await Task.Delay(options.PollInterval, clock, stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
        }
    }
}
