namespace MVFC.Outbox.Configuration;

/// <summary>Configures outbox routing, dispatch limits, retries and retention through the Outbox configuration section.</summary>
public sealed class OutboxOptions
{
    /// <summary>Execution mode. Defaults to ProducerOnly; ConsumerProducer also starts dispatch and cleanup.</summary>
    public OutboxMode Mode { get; set; } = OutboxMode.ProducerOnly;

    /// <summary>Maps destination GUIDs to broker topic names. Only the GUID is persisted; defaults to an empty map.</summary>
    public IDictionary<Guid, string> Topics { get; set; } = new Dictionary<Guid, string>();

    /// <summary>Maps custom-handler destination GUIDs to stable aggregate aliases registered with MapAggregate. Defaults to an empty map.</summary>
    public IDictionary<Guid, string> HandlerRoutes { get; set; } = new Dictionary<Guid, string>();

    /// <summary>Maximum messages reserved across all processing windows in one dispatch cycle. Defaults to 100; must be positive.</summary>
    public int BatchSize { get; set; } = 100;

    /// <summary>Maximum concurrent message operations per dispatcher, without ordering guarantees. Defaults to null, using BatchSize; must be positive when set.</summary>
    public int? MaxDegreeOfParallelism { get; set; }

    /// <summary>Cooperative timeout for persisting a result and minimum lease margin reserved for that confirmation. Defaults to 10 seconds; must be positive.</summary>
    public TimeSpan ConfirmationTimeout { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>Interval for collecting backlog snapshots. Defaults to null (disabled); must be positive when set. Enable only one collector per shared store.</summary>
    public TimeSpan? BacklogSamplingInterval { get; set; }

    /// <summary>Maximum messages (entities multiplied by destinations) accepted in one enqueue request. Defaults to 1000; must be positive.</summary>
    public int MaximumEnqueueBatchSize { get; set; } = 1000;

    /// <summary>Maximum UTF-8 JSON payload bytes per message, excluding broker metadata overhead. Defaults to 1,000,000; must be positive.</summary>
    public int MaximumPayloadBytes { get; set; } = 1_000_000;

    /// <summary>Maximum persisted failures, including the first failure, before automatic retries stop. Defaults to 10; must be positive.</summary>
    public int MaximumAttempts { get; set; } = 10;

    /// <summary>Number of fresh-first dispatch cycles before a retry-first cycle. Defaults to 4; must be positive.</summary>
    public int FreshBatchesBeforeRetry { get; set; } = 4;

    /// <summary>Delay between worker cycles, including failed cycles. Defaults to 1 second; must be positive.</summary>
    public TimeSpan PollInterval { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Exclusive reservation duration. Defaults to 2 minutes; must exceed PublishTimeout plus ConfirmationTimeout, and HandlerTimeout plus ConfirmationTimeout when handlers are configured.</summary>
    public TimeSpan LeaseDuration { get; set; } = TimeSpan.FromMinutes(2);

    /// <summary>Cooperative broker publication timeout per message. Defaults to 30 seconds; must be positive. Its cancellation does not cancel the worker token.</summary>
    public TimeSpan PublishTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Cooperative custom-handler timeout per message. Defaults to 30 seconds; must be positive when handlers are configured. Its cancellation does not cancel the worker token.</summary>
    public TimeSpan HandlerTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Initial exponential retry window, with a randomized delay between 50% and 100% of the window. Defaults to 5 seconds; must be positive.</summary>
    public TimeSpan InitialRetryDelay { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>Upper bound for the exponential retry window before jitter. Defaults to 15 minutes; must be at least InitialRetryDelay.</summary>
    public TimeSpan MaximumRetryDelay { get; set; } = TimeSpan.FromMinutes(15);

    /// <summary>Retention of successfully processed messages, measured from completion. Defaults to 7 days; must be positive.</summary>
    public TimeSpan ProcessedRetention { get; set; } = TimeSpan.FromDays(7);

    /// <summary>Interval between worker cleanup sweeps for expired processed messages. Defaults to 5 minutes; must be positive.</summary>
    public TimeSpan CleanupInterval { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>Maximum expired processed messages deleted per worker cleanup sweep. Defaults to 1000; must be positive. Does not limit MongoDB native TTL cleanup.</summary>
    public int CleanupBatchSize { get; set; } = 1000;

    /// <summary>Validates routing, positive limits and the lease margin required by publication and handler timeouts.</summary>
    public void Validate()
    {
        if (!Enum.IsDefined(Mode) || (Topics.Count == 0 && HandlerRoutes.Count == 0) ||
            Topics.Any(x => x.Key == Guid.Empty || string.IsNullOrWhiteSpace(x.Value)) ||
            HandlerRoutes.Any(x => x.Key == Guid.Empty || string.IsNullOrWhiteSpace(x.Value)))
        {
            throw new InvalidOperationException("Configure a valid mode and at least one topic or handler route.");
        }

        if (BatchSize <= 0 || MaximumEnqueueBatchSize <= 0 || MaximumPayloadBytes <= 0 ||
            MaximumAttempts <= 0 || FreshBatchesBeforeRetry <= 0 || CleanupBatchSize <= 0 || MaxDegreeOfParallelism is <= 0)
        {
            throw new InvalidOperationException("Batch, payload and attempt limits must be positive.");
        }

        if (PollInterval <= TimeSpan.Zero || PublishTimeout <= TimeSpan.Zero ||
            ConfirmationTimeout <= TimeSpan.Zero || LeaseDuration - PublishTimeout <= ConfirmationTimeout || InitialRetryDelay <= TimeSpan.Zero ||
            MaximumRetryDelay < InitialRetryDelay || ProcessedRetention <= TimeSpan.Zero ||
            CleanupInterval <= TimeSpan.Zero)
        {
            throw new InvalidOperationException("Durations must be positive and the lease must exceed the publication timeout.");
        }

        if (BacklogSamplingInterval is { } sampling && sampling <= TimeSpan.Zero)
            throw new InvalidOperationException("BacklogSamplingInterval must be positive when configured.");

        if (HandlerRoutes.Count > 0 && (HandlerTimeout <= TimeSpan.Zero || LeaseDuration - HandlerTimeout <= ConfirmationTimeout))
        {
            throw new InvalidOperationException("HandlerTimeout must be positive and shorter than LeaseDuration.");
        }
    }
}
