namespace MVFC.Outbox.Publishing;

/// <summary>Staged receipts require the application transaction to commit.</summary>
public sealed record OutboxReceipt(IReadOnlyList<Guid> MessageIds, OutboxWriteState WriteState);
