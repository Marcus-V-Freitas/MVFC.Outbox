namespace MVFC.Outbox.Processing;

public sealed record OutboxDispatchResult(int Claimed, int Published, int Failed, int LostLeases)
{
    /// <summary>Successfully completed work, whether published or handled locally.</summary>
    public int Processed => Published;
}
