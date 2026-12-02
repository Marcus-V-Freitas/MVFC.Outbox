using System.Diagnostics;

namespace MVFC.Outbox.LoadBenchmarks;

internal sealed record TrialObservation(
    string Directory,
    Trial Trial,
    TimeSpan Elapsed,
    List<long> LockSamples,
    long? InitialDeadlocks,
    List<(Process Process, string Directory)> Workers);
