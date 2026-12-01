using MVFC.Outbox.Configuration;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Processing.Workers;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace MVFC.Outbox.Processing;

public sealed class OutboxWorker(
    IServiceScopeFactory scopes, OutboxOptions options, TimeProvider clock, ILogger<OutboxWorker> logger)
    : BackgroundService
{
    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        using CancellationTokenSource budget = new(options.ShutdownDrainTimeout, clock);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, budget.Token);

        await base.StopAsync(linked.Token).ConfigureAwait(false);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var scope = scopes.CreateAsyncScope();
        await using var disposal = scope.ConfigureAwait(false);
        var capable = scope.ServiceProvider.GetRequiredService<IOutboxStore>() is IOutboxExecutionStore;
        var slots = capable ? options.MaxDegreeOfParallelism ?? options.BatchSize : 1;

        if (!capable)
        {
            await RunSlotAsync(single: false, maintain: true, stoppingToken).ConfigureAwait(false);

            return;
        }

        await Task.WhenAll(Enumerable.Range(0, slots).Select(_ => RunSlotAsync(single: true, maintain: false, stoppingToken))
            .Append(RunMaintenanceAsync(stoppingToken))).ConfigureAwait(false);
    }

    private async Task RunSlotAsync(bool single, bool maintain, CancellationToken stoppingToken)
    {
        SlotState state = new(single, maintain, clock.GetUtcNow());

        while (!stoppingToken.IsCancellationRequested)
        {
            TimeSpan delay;

            try
            {
                delay = await RunCycleAsync(state, stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                OutboxLog.CycleFailed(logger, exception);

                state.Failures = Math.Min(state.Failures + 1, 30);
                delay = Backoff(state.Failures, options.InfrastructureBackoffMax);
            }

            if (!await WaitAsync(delay, stoppingToken).ConfigureAwait(false))
                break;
        }
    }

    private async Task<TimeSpan> RunCycleAsync(SlotState state, CancellationToken token)
    {
        var scope = scopes.CreateAsyncScope();
        await using var disposal = scope.ConfigureAwait(false);
        var retriesFirst = ++state.FreshBatches > options.FreshBatchesBeforeRetry;

        if (retriesFirst)
            state.FreshBatches = 0;

        var result = await DispatchAsync(scope.ServiceProvider, state.Single, retriesFirst, token).ConfigureAwait(false);

        state.EmptyCycles = result.Claimed == 0 ? Math.Min(state.EmptyCycles + 1, 30) : 0;

        var delay = PollingDelay(result, state.EmptyCycles);

        if (state.Maintain && clock.GetUtcNow() >= state.NextCleanup)
        {
            await CleanupAsync(scope.ServiceProvider, token).ConfigureAwait(false);

            state.NextCleanup = clock.GetUtcNow() + options.CleanupInterval;
        }

        state.Failures = 0;

        return delay;
    }

    private async Task<bool> WaitAsync(TimeSpan delay, CancellationToken token)
    {
        try
        {
            await Task.Delay(delay, clock, token).ConfigureAwait(false);

            return true;
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            return false;
        }
    }

    private TimeSpan PollingDelay(OutboxDispatchResult result, int emptyCycles)
    {
        if (result.Published + result.Failed > 0)
            return TimeSpan.Zero;

        return options.IdlePollMax is { } idle ? Backoff(emptyCycles, idle) : options.PollInterval;
    }

    private static ValueTask<OutboxDispatchResult> DispatchAsync(IServiceProvider provider, bool single, bool retriesFirst, CancellationToken token)
    {
        var dispatcher = provider.GetRequiredService<OutboxDispatcher>();

        return single ? dispatcher.DispatchSingleAsync(retriesFirst, token) : dispatcher.DispatchAsync(retriesFirst, token);
    }

    private async Task RunMaintenanceAsync(CancellationToken token)
    {
        var failures = 0;

        while (!token.IsCancellationRequested)
        {
            var delay = options.CleanupInterval;

            try
            {
                var scope = scopes.CreateAsyncScope();
                await using var disposal = scope.ConfigureAwait(false);

                await CleanupAsync(scope.ServiceProvider, token).ConfigureAwait(false);

                failures = 0;
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                OutboxLog.CycleFailed(logger, exception);

                failures = Math.Min(failures + 1, 30);
                delay = Backoff(failures, options.InfrastructureBackoffMax);
            }

            if (!await WaitAsync(delay, token).ConfigureAwait(false))
                break;
        }
    }

    private async Task CleanupAsync(IServiceProvider provider, CancellationToken token)
    {
        var store = provider.GetRequiredService<IOutboxStore>();
        var batches = store is IOutboxExecutionStore { SupportsCleanupBatching: true } ? options.CleanupBatchesPerCycle : 1;

        for (var batch = 0; batch < batches; batch++)
        {
            token.ThrowIfCancellationRequested();

            if (await store.DeleteExpiredAsync(clock.GetUtcNow().UtcDateTime, options.CleanupBatchSize, token).ConfigureAwait(false) < options.CleanupBatchSize)
                break;
        }
    }

    private TimeSpan Backoff(int attempts, TimeSpan maximum)
    {
        var ceiling = Math.Min(maximum.TotalMilliseconds, options.PollInterval.TotalMilliseconds * Math.Pow(2, Math.Min(attempts, 30)));

        return TimeSpan.FromMilliseconds(Math.Max(options.PollInterval.TotalMilliseconds, ceiling * (0.5 + Random.Shared.NextDouble() * 0.5)));
    }
}
