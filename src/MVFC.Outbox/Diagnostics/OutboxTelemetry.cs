using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace MVFC.Outbox.Diagnostics;

/// <summary>Optional listener-based instrumentation. No exporter or payload capture is enabled by this library.</summary>
public static class OutboxTelemetry
{
    public const string SourceName = "MVFC.Outbox";

    public static ActivitySource ActivitySource { get; } = new ActivitySource(SourceName);

    public static Meter Meter { get; } = new Meter(SourceName);

    internal static Counter<long> Staged { get; } = Meter.CreateCounter<long>("outbox.staged", "{message}");

    internal static Counter<long> Enqueued { get; } = Meter.CreateCounter<long>("outbox.enqueued", "{message}");

    internal static Counter<long> Attempts { get; } = Meter.CreateCounter<long>("outbox.processing.attempts", "{message}");

    internal static Counter<long> Processed { get; } = Meter.CreateCounter<long>("outbox.processed", "{message}");

    internal static Counter<long> Failed { get; } = Meter.CreateCounter<long>("outbox.failed", "{message}");

    internal static Counter<long> Retry { get; } = Meter.CreateCounter<long>("outbox.retry", "{message}");

    internal static Counter<long> LeaseLost { get; } = Meter.CreateCounter<long>("outbox.lease_lost", "{message}");

    internal static Counter<long> Timeout { get; } = Meter.CreateCounter<long>("outbox.timeout", "{message}");

    internal static UpDownCounter<long> Inflight { get; } = Meter.CreateUpDownCounter<long>("outbox.inflight", "{operation}");

    internal static Histogram<double> ProcessingDuration { get; } = Meter.CreateHistogram<double>("outbox.processing.duration", "s");

    internal static Histogram<double> PersistenceDuration { get; } = Meter.CreateHistogram<double>("outbox.store.operation.duration", "s");

    internal static TagList Tags(string provider, string destination) => new TagList()
    {
        { "provider", provider }, { "destination.kind", destination },
    };

    internal static void RecordConfirmation(bool saved, bool success, bool terminal, string provider, string destination)
    {
        var counter = (saved, success, terminal) switch
        {
            (false, _, _) => LeaseLost,
            (true, true, _) => Processed,
            (true, false, true) => Failed,
            _ => Retry,
        };

        counter.Add(1, Tags(provider, destination));
    }
}
