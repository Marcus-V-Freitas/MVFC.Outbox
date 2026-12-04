using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Processing.Workers;

namespace MVFC.Outbox.Processing;

public sealed class OutboxWorker(
    IServiceScopeFactory scopes, OutboxOptions options, TimeProvider clock, ILogger<OutboxWorker> logger)
    : BackgroundService
{
    private readonly IServiceScopeFactory _scopes = scopes;

    private readonly OutboxOptions _options = options;

    private readonly TimeProvider _clock = clock;

    private readonly ILogger<OutboxWorker> _logger = logger;

    private readonly OutboxCleanup _cleanup = new OutboxCleanup(options, clock);

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        using var budget = new CancellationTokenSource(_options.ShutdownDrainTimeout, _clock);

        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, budget.Token);

        await base.StopAsync(linked.Token).ConfigureAwait(false);
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var slots = _options.Parallelism;

        return Task.WhenAll(Enumerable.Range(0, slots).Select(_ => RunSlotAsync(stoppingToken))
            .Append(RunMaintenanceAsync(stoppingToken)));
    }

    private async Task RunSlotAsync(CancellationToken stoppingToken)
    {
        var state = new SlotState();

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
                _logger.CycleFailed(exception);

                delay = Backoff(state.RecordFailure(), _options.InfrastructureBackoffMax);
            }

            if (!await WaitAsync(delay, stoppingToken).ConfigureAwait(false))
                break;
        }
    }

    private async Task<TimeSpan> RunCycleAsync(SlotState state, CancellationToken token)
    {
        var scope = _scopes.CreateAsyncScope();

        await using var disposal = scope.ConfigureAwait(false);

        var retriesFirst = state.TakeRetryTurn(_options);

        var dispatcher = scope.ServiceProvider.GetRequiredService<OutboxDispatcher>();

        var result = await dispatcher.DispatchSingleAsync(retriesFirst, token).ConfigureAwait(false);

        state.RecordResult(result);

        var delay = PollingDelay(result, state.EmptyCycles);

        state.RecordSuccess();

        return delay;
    }

    private async Task<bool> WaitAsync(TimeSpan delay, CancellationToken token)
    {
        try
        {
            await Task.Delay(delay, _clock, token).ConfigureAwait(false);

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

        return _options.IdlePollMax is { } idle ? Backoff(emptyCycles, idle) : _options.PollInterval;
    }

    private async Task RunMaintenanceAsync(CancellationToken token)
    {
        var failures = 0;

        while (!token.IsCancellationRequested)
        {
            var delay = _options.CleanupInterval;

            try
            {
                var scope = _scopes.CreateAsyncScope();

                await using var disposal = scope.ConfigureAwait(false);

                var persistence = (IOutboxExecutionPersistence)scope.ServiceProvider.GetRequiredService<IOutboxPersistence>();

                await _cleanup.RunAsync(persistence, token).ConfigureAwait(false);

                failures = 0;
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                _logger.CycleFailed(exception);

                failures = Math.Min(failures + 1, 30);
                delay = Backoff(failures, _options.InfrastructureBackoffMax);
            }

            if (!await WaitAsync(delay, token).ConfigureAwait(false))
                break;
        }
    }

    private TimeSpan Backoff(int attempts, TimeSpan maximum)
    {
        var ceiling = Math.Min(maximum.TotalMilliseconds, _options.PollInterval.TotalMilliseconds * Math.Pow(2, Math.Min(attempts, 30)));

        return TimeSpan.FromMilliseconds(Math.Max(_options.PollInterval.TotalMilliseconds, ceiling * (0.5 + Random.Shared.NextDouble() * 0.5)));
    }
}
