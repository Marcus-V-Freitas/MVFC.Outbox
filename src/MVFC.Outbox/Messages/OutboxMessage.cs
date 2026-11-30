namespace MVFC.Outbox.Messages;

/// <summary>A durable publication or handler intent. Physical topic names are never stored here.</summary>
public sealed class OutboxMessage
{
    public Guid Id { get; set; }

    public Guid TopicId { get; set; }

    public OutboxDestinationKind DestinationKind { get; set; }

    public string AggregateId { get; set; } = "";

    public string AggregateType { get; set; } = "";

    public string MessageType { get; set; } = "";

    public string? ProjectId { get; set; }

    public string? AttributesJson { get; set; }

    public int SchemaVersion { get; set; } = 1;

    public string Payload { get; set; } = "";

    public OutboxStatus Status { get; set; }

    public int Priority { get; set; }

    public DateTime CreatedAtUtc { get; set; }

    public DateTime QueuedAtUtc { get; set; }

    public DateTime NextAttemptAtUtc { get; set; }

    public DateTime? ProcessedAtUtc { get; set; }

    public DateTime? ExpiresAtUtc { get; set; }

    public int Attempts { get; set; }

    public bool IsTerminal { get; set; }

    public string? LastErrorCode { get; set; }

    public Guid? LeaseToken { get; set; }

    public DateTime? LeaseUntilUtc { get; set; }

    public long Version { get; set; }
}
