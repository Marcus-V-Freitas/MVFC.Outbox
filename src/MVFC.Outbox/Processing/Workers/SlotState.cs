using MVFC.Outbox.Configuration;

namespace MVFC.Outbox.Processing.Workers;

internal sealed class SlotState
{
    private int FreshBatches { get; set; }

    public int EmptyCycles { get; private set; }

    public int Failures { get; private set; }

    public bool TakeRetryTurn(OutboxOptions options)
    {
        var retriesFirst = ++FreshBatches > options.FreshBatchesBeforeRetry;

        if (retriesFirst)
            FreshBatches = 0;

        return retriesFirst;
    }

    public void RecordResult(OutboxDispatchResult result) =>
        EmptyCycles = result.Claimed == 0 ? Math.Min(EmptyCycles + 1, 30) : 0;

    public int RecordFailure()
    {
        Failures = Math.Min(Failures + 1, 30);

        return Failures;
    }

    public void RecordSuccess() => Failures = 0;
}
