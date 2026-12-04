using System.Diagnostics;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Persistence;

namespace MVFC.Outbox.Diagnostics;

internal sealed class OutboxBacklogMonitor(
    IServiceScopeFactory scopes, OutboxOptions options, TimeProvider clock, ILogger<OutboxBacklogMonitor> logger) : BackgroundService
{
    private readonly IServiceScopeFactory _scopes = scopes;

    private readonly OutboxOptions _options = options;

    private readonly TimeProvider _clock = clock;

    private readonly ILogger<OutboxBacklogMonitor> _logger = logger;

    private readonly Meter _meter = new Meter(OutboxTelemetry.SourceName);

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
                await Task.Delay(_options.BacklogSamplingInterval!.Value, _clock, stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                _logger.CycleFailed(exception);
                await Task.Delay(_options.BacklogSamplingInterval!.Value, _clock, stoppingToken).ConfigureAwait(false);
            }
        }
    }

    private async Task SampleAsync(CancellationToken token)
    {
        var scope = _scopes.CreateAsyncScope();

        await using var disposal = scope.ConfigureAwait(false);

        var persistence = scope.ServiceProvider.GetRequiredService<IOutboxPersistence>();

        if (persistence is not IOutboxBacklogReader reader)
            throw new InvalidOperationException("This persistence provider does not implement IOutboxBacklogReader.");

        var started = Stopwatch.GetTimestamp();

        var next = await reader.ReadBacklogAsync(_clock.GetUtcNow().UtcDateTime, token).ConfigureAwait(false);

        Volatile.Write(ref snapshot, next);

        OutboxTelemetry.PersistenceDuration.Record(Stopwatch.GetElapsedTime(started).TotalSeconds, new KeyValuePair<string, object?>("provider", persistence.GetType().Name), new KeyValuePair<string, object?>("operation", "backlog"));
    }

    private IEnumerable<Measurement<long>> ObservePending()
    {
        if (Volatile.Read(ref snapshot) is { } current)
            yield return new Measurement<long>(current.Pending);
    }

    private IEnumerable<Measurement<double>> ObserveAge()
    {
        if (Volatile.Read(ref snapshot) is { } current)
        {
            yield return new Measurement<double>(current.OldestCreatedAtUtc is { } oldest
                ? Math.Max(0, (_clock.GetUtcNow().UtcDateTime - oldest).TotalSeconds) : 0);
        }
    }
}
