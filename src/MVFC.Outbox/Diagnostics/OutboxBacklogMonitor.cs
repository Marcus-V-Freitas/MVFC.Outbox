using System.Diagnostics;
using System.Diagnostics.Metrics;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace MVFC.Outbox.Diagnostics;

internal sealed class OutboxBacklogMonitor(
    IServiceScopeFactory scopes, OutboxOptions options, TimeProvider clock, ILogger<OutboxBacklogMonitor> logger) : BackgroundService
{
    private readonly Meter _meter = new(OutboxTelemetry.SourceName);
    private OutboxBacklogSnapshot? snapshot;

    public override void Dispose()
    {
        _meter.Dispose();
        base.Dispose();
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _meter.CreateObservableGauge("outbox.pending", ObservePending, "{message}");
        _meter.CreateObservableGauge("outbox.oldest_pending.age", ObserveAge, "s");

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await SampleAsync(stoppingToken).ConfigureAwait(false);
                await Task.Delay(options.BacklogSamplingInterval!.Value, clock, stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                OutboxLog.CycleFailed(logger, exception);
                await Task.Delay(options.BacklogSamplingInterval!.Value, clock, stoppingToken).ConfigureAwait(false);
            }
        }
    }

    private async Task SampleAsync(CancellationToken token)
    {
        var scope = scopes.CreateAsyncScope();
        await using var disposal = scope.ConfigureAwait(false);
        var store = scope.ServiceProvider.GetRequiredService<IOutboxStore>();

        if (store is not IOutboxBacklogReader reader)
            throw new InvalidOperationException("This store does not implement IOutboxBacklogReader.");

        var started = Stopwatch.GetTimestamp();
        var next = await reader.ReadBacklogAsync(clock.GetUtcNow().UtcDateTime, token).ConfigureAwait(false);

        Volatile.Write(ref snapshot, next);

        OutboxTelemetry.StoreDuration.Record(Stopwatch.GetElapsedTime(started).TotalSeconds, new KeyValuePair<string, object?>("provider", store.GetType().Name), new("operation", "backlog"));
    }

    private IEnumerable<Measurement<long>> ObservePending()
    {
        if (Volatile.Read(ref snapshot) is { } current)
            yield return new(current.Pending);
    }

    private IEnumerable<Measurement<double>> ObserveAge()
    {
        if (Volatile.Read(ref snapshot) is { } current)
        {
            yield return new(current.OldestCreatedAtUtc is { } oldest
                ? Math.Max(0, (clock.GetUtcNow().UtcDateTime - oldest).TotalSeconds) : 0);
        }
    }
}
