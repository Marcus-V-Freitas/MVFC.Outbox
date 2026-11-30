namespace MVFC.Outbox.Persistence;

public sealed record OutboxBacklogSnapshot(long Pending, DateTime? OldestCreatedAtUtc);
