namespace MVFC.Outbox.Processing.Dispatching;

/// <summary>Accumulates results on the dispatching flow, after individual operations finish.</summary>
internal sealed class DispatchTotals
{
    private int Claimed { get; set; }

    private int Published { get; set; }

    private int Failed { get; set; }

    private int LostLeases { get; set; }

    public void Add(OutboxDispatchResult result)
    {
        Claimed += result.Claimed;
        Published += result.Published;
        Failed += result.Failed;
        LostLeases += result.LostLeases;
    }

    public OutboxDispatchResult ToResult() => new OutboxDispatchResult(Claimed, Published, Failed, LostLeases);
}
