namespace MVFC.Outbox.Messages;

public enum OutboxStatus
{
    Pending = 0,
    Error = 1,
    Processed = 2,
}
