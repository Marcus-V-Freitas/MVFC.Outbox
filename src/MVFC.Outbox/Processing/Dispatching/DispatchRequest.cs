namespace MVFC.Outbox.Processing.Dispatching;

internal sealed record DispatchRequest(bool RetriesFirst, int Parallelism, int BatchSize);
