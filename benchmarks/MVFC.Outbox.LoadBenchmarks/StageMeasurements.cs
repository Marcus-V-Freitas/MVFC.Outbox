using System.Collections.Concurrent;

namespace MVFC.Outbox.LoadBenchmarks;

internal sealed class StageMeasurements
{
    private readonly ConcurrentDictionary<string, ConcurrentQueue<double>> _samples = new ConcurrentDictionary<string, ConcurrentQueue<double>>(StringComparer.Ordinal);

    internal void Record(string stage, double milliseconds) => _samples.GetOrAdd(stage, _ => new ConcurrentQueue<double>()).Enqueue(milliseconds);

    internal object Snapshot() => _samples.OrderBy(pair => pair.Key, StringComparer.Ordinal).ToDictionary(pair => pair.Key, pair => Summarize(pair.Value.ToArray()), StringComparer.Ordinal);

    private static object Summarize(double[] samples)
    {
        Array.Sort(samples);

        return new
        {
            Count = samples.Length,
            TotalMs = samples.Sum(),
            MeanMs = samples.Average(),
            P95Ms = samples[(int)Math.Ceiling(samples.Length * .95) - 1],
            MaxMs = samples[^1]
        };
    }
}
