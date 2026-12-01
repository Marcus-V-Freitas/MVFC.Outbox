namespace MVFC.Outbox.Publishing;

public enum OutboxWriteState
{
    Staged = 0,
    Persisted = 1,
}
