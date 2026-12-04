namespace MVFC.Outbox.Messages;

/// <summary>A durable publication or handler intent. Physical topic names are never stored here.</summary>
public sealed class OutboxMessage
{
    public Guid Id { get; set; }

    /// <summary>Logical destination GUID, resolved through Topics or HandlerRoutes during delivery.</summary>
    public Guid EventType { get; set; }

    public OutboxDestinationKind DestinationKind { get; set; }

    public string AggregateId { get; set; } = "";

    public string AggregateType { get; set; } = "";

    public string MessageType { get; set; } = "";

    public string? ProjectId { get; set; }

    /// <summary>Optional publication attributes encoded as a JSON object.</summary>
    public string? Attributes { get; set; }

    public int SchemaVersion { get; set; } = 1;

    public string Payload { get; set; } = "";

    public OutboxStatus Status { get; set; }

    public int Priority { get; set; }

    public DateTime CreatedAtUtc { get; set; }

    /// <summary>Start of the latest successful acquisition. Renewal preserves it; administrative requeue clears it.</summary>
    public DateTime? ClaimedAtUtc { get; set; }

    public DateTime QueuedAtUtc { get; set; }

    public DateTime NextAttemptAtUtc { get; set; }

    public DateTime? ProcessedAtUtc { get; set; }

    public DateTime? ExpiresAtUtc { get; set; }

    /// <summary>Persisted processing failures, including the first failure. Administrative requeue resets the count.</summary>
    public int RetryCount { get; set; }

    public bool IsTerminal { get; set; }

    /// <summary>Stable error code from the latest persisted processing failure.</summary>
    public string? Error { get; set; }

    public Guid? LeaseToken { get; set; }

    public DateTime? LeaseUntilUtc { get; set; }

    public long Version { get; set; }
}
