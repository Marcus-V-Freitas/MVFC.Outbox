namespace MVFC.Outbox.Processing.Dispatching;

internal sealed class DispatchCycle(DispatchRequest request)
{
    private readonly DispatchTotals _totals = new DispatchTotals();

    public DispatchRequest Request { get; } = request;

    public List<Task<OutboxDispatchResult>> Active { get; } = [];

    public int Claimed { get; set; }

    public bool Exhausted { get; set; }

    public Exception? ReservationFailure { get; set; }

    public OutboxDispatchResult Total => _totals.ToResult();

    public bool HasWork(CancellationToken token) =>
        Active.Count > 0 || (!Exhausted && Claimed < Request.BatchSize && !token.IsCancellationRequested);

    public bool CanStartMessages(CancellationToken token) =>
        !Exhausted && !token.IsCancellationRequested && Claimed < Request.BatchSize && Active.Count < Request.Parallelism;

    public int AvailableCount => Math.Min(Request.Parallelism - Active.Count, Request.BatchSize - Claimed);

    public void Record(OutboxDispatchResult result) => _totals.Add(result);
}
