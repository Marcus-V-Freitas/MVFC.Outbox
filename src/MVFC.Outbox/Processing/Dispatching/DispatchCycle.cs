namespace MVFC.Outbox.Processing.Dispatching;

internal sealed class DispatchCycle(DispatchRequest request)
{
    public DispatchRequest Request { get; } = request;
    public List<Task<OutboxDispatchResult>> Active { get; } = [];
    public int Claimed { get; set; }
    public bool Exhausted { get; set; }
    public Exception? ReservationFailure { get; set; }
    public OutboxDispatchResult Total { get; set; } = new(0, 0, 0, 0);
}
