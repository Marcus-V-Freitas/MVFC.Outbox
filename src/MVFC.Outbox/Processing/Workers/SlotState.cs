namespace MVFC.Outbox.Processing.Workers;

internal sealed class SlotState(bool single, bool maintain, DateTimeOffset nextCleanup)
{
    public bool Single { get; } = single;
    public bool Maintain { get; } = maintain;
    public DateTimeOffset NextCleanup { get; set; } = nextCleanup;
    public int FreshBatches { get; set; }
    public int EmptyCycles { get; set; }
    public int Failures { get; set; }
}
