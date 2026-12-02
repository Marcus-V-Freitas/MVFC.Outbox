using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text.Json;
using Google.Api.Gax;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.GcpPubSub.Extensions;
using MVFC.Outbox.Transport;

namespace MVFC.Outbox.LoadBenchmarks;

internal static class LoadWorker
{
    internal static readonly Guid TopicId = Guid.Parse("78214bd7-451a-4896-88be-08d7fcfdc32a");

    internal static IHost CreateHost(bool worker, StageMeasurements? stages = null)
    {
        var builder = Host.CreateApplicationBuilder();

        builder.Logging.ClearProviders();
        builder.Logging.AddSimpleConsole();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Services.AddOutbox(new ConfigurationBuilder().Build(), outbox =>
        {
            outbox.Options.Topics[TopicId] = "load-benchmark";
            outbox.Options.MaxDegreeOfParallelism = int.Parse(Environment.GetEnvironmentVariable("OUTBOX_LOAD_SLOTS") ?? "4", System.Globalization.CultureInfo.InvariantCulture);
            outbox.Options.EnableLeaseRenewal = !string.Equals(Environment.GetEnvironmentVariable("OUTBOX_LOAD_RENEWAL"), "false", StringComparison.Ordinal);
            outbox.Options.BatchSize = 100;
            outbox.Options.PollInterval = TimeSpan.FromMilliseconds(20);
            outbox.MapAggregate<LoadMessage, Guid>(message => message.Id, "load-benchmark");
            LoadDatabase.Configure(outbox, stages);
            outbox.UseGcpPubSub(options =>
            {
                options.ProjectId = "outbox-load";
                options.EmulatorDetection = EmulatorDetection.EmulatorOnly;
                options.AutoProvision = false;
            });

            if (string.Equals(Environment.GetEnvironmentVariable("OUTBOX_LOAD_TRANSPORT"), "noop", StringComparison.Ordinal))
            {
                builder.Services.AddScoped<IOutboxTransport, NoOpTransport>();
            }

            if (worker)
            {
                outbox.ConsumerProducer();
            }
        });

        return builder.Build();
    }

    internal static async Task RunAsync(string directory, CancellationToken cancellationToken)
    {
        long processed = 0;
        long lostLeases = 0;
        long retries = 0;

        var stages = new StageMeasurements();

        using var concurrency = new ConcurrencyCounter(stages);

        using var activities = CreateActivities(stages);

        ActivitySource.AddActivityListener(activities);

        using var listener = new MeterListener();

        listener.InstrumentPublished = (instrument, meter) =>
        {
            if (string.Equals(instrument.Meter.Name, OutboxTelemetry.SourceName, StringComparison.Ordinal))
            {
                meter.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, _, _) =>
        {
            switch (instrument.Name)
            {
                case "outbox.processed":
                    Interlocked.Add(ref processed, value);
                    break;
                case "outbox.lease_lost":
                    Interlocked.Add(ref lostLeases, value);
                    break;
                case "outbox.retry":
                    Interlocked.Add(ref retries, value);
                    break;
            }
        });
        listener.Start();

        listener.SetMeasurementEventCallback<double>((instrument, value, tags, _) => RecordDuration(stages, instrument, value, tags));

        using var host = CreateHost(worker: true, stages);

        await File.WriteAllTextAsync(Path.Combine(directory, "ready"), "ready", cancellationToken).ConfigureAwait(false);

        await WaitForFileAsync(Path.Combine(directory, "start"), cancellationToken).ConfigureAwait(false);

        var startup = Stopwatch.StartNew();

        await host.StartAsync(cancellationToken).ConfigureAwait(false);
        startup.Stop();
        await WaitForFileAsync(Path.Combine(directory, "stop"), cancellationToken).ConfigureAwait(false);
        await host.StopAsync(cancellationToken).ConfigureAwait(false);

        await File.WriteAllTextAsync(Path.Combine(directory, "metrics.json"),
            JsonSerializer.Serialize(new { Processed = processed, LostLeases = lostLeases, Retries = retries, OptimisticConflicts = concurrency.Count, SaveConcurrencyFailures = concurrency.SaveConcurrencyFailures, HostStartMs = startup.Elapsed.TotalMilliseconds, Stages = stages.Snapshot() }), cancellationToken).ConfigureAwait(false);
    }

    internal static async Task WaitForFileAsync(string path, CancellationToken cancellationToken)
    {
        while (!File.Exists(path))
        {
            await Task.Delay(25, cancellationToken).ConfigureAwait(false);
        }
    }

    private static ActivityListener CreateActivities(StageMeasurements stages) => new ActivityListener
    {
        ShouldListenTo = source => string.Equals(source.Name, OutboxTelemetry.SourceName, StringComparison.Ordinal),
        Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
        ActivityStopped = activity => stages.Record(activity.OperationName, activity.Duration.TotalMilliseconds)
    };

    private static void RecordDuration(StageMeasurements stages, Instrument instrument, double value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        foreach (var tag in tags)
        {
            if (string.Equals(tag.Key, "operation", StringComparison.Ordinal))
            {
                stages.Record($"{instrument.Name}.{tag.Value}", value * 1000);

                return;
            }
        }

        stages.Record(instrument.Name, value * 1000);
    }
}
