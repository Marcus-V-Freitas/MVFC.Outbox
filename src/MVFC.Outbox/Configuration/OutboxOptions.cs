namespace MVFC.Outbox.Configuration;

/// <summary>Configures outbox routing, dispatch limits, retries and retention through the Outbox configuration section.</summary>
public sealed class OutboxOptions
{
    /// <summary>Optional technical overrides. Legacy flat properties forward to the same values.</summary>
    public OutboxAdvancedOptions Advanced { get; } = new OutboxAdvancedOptions();

    internal int Parallelism => MaxDegreeOfParallelism ?? 5;

    /// <summary>Execution mode. Defaults to ProducerOnly; ConsumerProducer also starts dispatch and cleanup.</summary>
    public OutboxMode Mode { get; set; } = OutboxMode.ProducerOnly;

    /// <summary>Maps destination GUIDs to broker topic names. Only the GUID is persisted; defaults to an empty map.</summary>
    public IDictionary<Guid, string> Topics { get; set; } = new Dictionary<Guid, string>();

    /// <summary>Maps custom-handler destination GUIDs to stable aggregate aliases registered with MapAggregate. Defaults to an empty map.</summary>
    public IDictionary<Guid, string> HandlerRoutes { get; set; } = new Dictionary<Guid, string>();

    /// <summary>Maximum messages reserved across all processing windows in one dispatch cycle. Defaults to 100; must be positive.</summary>
    public int BatchSize
    {
        get => Advanced.BatchSize;
        set => Advanced.BatchSize = value;
    }

    /// <summary>Maximum concurrent message operations per dispatcher, without ordering guarantees. Defaults to null, using five independent processing slots; must be positive when set.</summary>
    public int? MaxDegreeOfParallelism { get; set; }

    /// <summary>Automatic lease renewal during execution and confirmation. Defaults to true; disabling it bounds execution to the existing lease.</summary>
    public bool EnableLeaseRenewal
    {
        get => Advanced.EnableLeaseRenewal;
        set => Advanced.EnableLeaseRenewal = value;
    }

    /// <summary>Heartbeat interval, ignored when renewal is disabled. Null uses one third of LeaseDuration; when enabled, must be positive and leave room for confirmation and clock skew.</summary>
    public TimeSpan? LeaseRenewalInterval
    {
        get => Advanced.LeaseRenewalInterval;
        set => Advanced.LeaseRenewalInterval = value;
    }

    /// <summary>Maximum supported relative UTC clock difference between replicas. Defaults to zero, requiring synchronized clocks; no absolute protection is claimed outside this bound.</summary>
    public TimeSpan ClockSkewTolerance
    {
        get => Advanced.ClockSkewTolerance;
        set => Advanced.ClockSkewTolerance = value;
    }

    /// <summary>Maximum persistence attempts for a definitive result and transient renewal recovery, without executing the message again. Defaults to 3.</summary>
    public int ConfirmationRetryAttempts
    {
        get => Advanced.ConfirmationRetryAttempts;
        set => Advanced.ConfirmationRetryAttempts = value;
    }

    /// <summary>Maximum time allowed for confirmation and renewal after admission stops. Defaults to 20 seconds; configure host and orchestrator shutdown budgets above this value.</summary>
    public TimeSpan ShutdownDrainTimeout
    {
        get => Advanced.ShutdownDrainTimeout;
        set => Advanced.ShutdownDrainTimeout = value;
    }

    /// <summary>Ceiling for infrastructure backoff. Defaults to 30 seconds; must be at least PollInterval.</summary>
    public TimeSpan InfrastructureBackoffMax
    {
        get => Advanced.InfrastructureBackoffMax;
        set => Advanced.InfrastructureBackoffMax = value;
    }

    /// <summary>Optional ceiling for idle polling. Null preserves fixed polling; must be at least PollInterval when configured.</summary>
    public TimeSpan? IdlePollMax
    {
        get => Advanced.IdlePollMax;
        set => Advanced.IdlePollMax = value;
    }

    /// <summary>Maximum cleanup batches per worker cycle. Defaults to 1; SQL applications can increase this without changing retention.</summary>
    public int CleanupBatchesPerCycle
    {
        get => Advanced.CleanupBatchesPerCycle;
        set => Advanced.CleanupBatchesPerCycle = value;
    }

    /// <summary>Optional code-configured execution exception classifier. Null or a throwing classifier preserves retryable exceptions; classifier failures are logged. Cancellation never proves absence of external effects.</summary>
    public Func<Exception, OutboxFailureKind>? FailureClassifier { get; set; }

    /// <summary>Cooperative timeout for persisting a result and minimum lease margin reserved for that confirmation. Defaults to 10 seconds; must be positive.</summary>
    public TimeSpan ConfirmationTimeout
    {
        get => Advanced.ConfirmationTimeout;
        set => Advanced.ConfirmationTimeout = value;
    }

    /// <summary>Interval for collecting backlog snapshots. Defaults to null (disabled); must be positive when set. Enable only one collector per shared database.</summary>
    public TimeSpan? BacklogSamplingInterval
    {
        get => Advanced.BacklogSamplingInterval;
        set => Advanced.BacklogSamplingInterval = value;
    }

    /// <summary>Maximum messages (entities multiplied by destinations) accepted in one enqueue request. Defaults to 1000; must be positive.</summary>
    public int MaximumEnqueueBatchSize
    {
        get => Advanced.MaximumEnqueueBatchSize;
        set => Advanced.MaximumEnqueueBatchSize = value;
    }

    /// <summary>Maximum UTF-8 JSON payload bytes per message, excluding broker metadata overhead. Defaults to 1,000,000; must be positive.</summary>
    public int MaximumPayloadBytes
    {
        get => Advanced.MaximumPayloadBytes;
        set => Advanced.MaximumPayloadBytes = value;
    }

    /// <summary>Maximum persisted failures, including the first failure, before automatic retries stop. Defaults to 10; must be positive.</summary>
    public int MaximumAttempts { get; set; } = 10;

    /// <summary>Number of fresh-first dispatch cycles before a retry-first cycle. Defaults to 4; must be positive.</summary>
    public int FreshBatchesBeforeRetry
    {
        get => Advanced.FreshBatchesBeforeRetry;
        set => Advanced.FreshBatchesBeforeRetry = value;
    }

    /// <summary>Minimum polling delay without progress and base for idle/infrastructure backoff. Healthy cycles with progress continue immediately. Defaults to 1 second; must be positive.</summary>
    public TimeSpan PollInterval
    {
        get => Advanced.PollInterval;
        set => Advanced.PollInterval = value;
    }

    /// <summary>Exclusive reservation duration. Calculated with a two-minute minimum unless explicitly overridden. Must fit renewal and confirmation margins; without renewal it must also exceed execution timeouts plus ConfirmationTimeout.</summary>
    public TimeSpan LeaseDuration
    {
        get => Advanced.LeaseDuration ?? OutboxTiming.CalculateLease(this);
        set => Advanced.LeaseDuration = value;
    }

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
    public TimeSpan CleanupInterval
    {
        get => Advanced.CleanupInterval;
        set => Advanced.CleanupInterval = value;
    }

    /// <summary>Maximum expired processed messages deleted per worker cleanup sweep. Defaults to 1000; must be positive. Does not limit MongoDB native TTL cleanup.</summary>
    public int CleanupBatchSize
    {
        get => Advanced.CleanupBatchSize;
        set => Advanced.CleanupBatchSize = value;
    }

    /// <summary>Validates routing, positive limits and the lease margin required by publication and handler timeouts.</summary>
    public void Validate()
    {
        ValidateRouting();
        ValidateLimits();
        ValidateDurations();

        if (BacklogSamplingInterval is { } sampling && sampling <= TimeSpan.Zero)
            throw new InvalidOperationException("BacklogSamplingInterval must be positive when configured.");

        ValidateExecution();
    }

    private void ValidateRouting()
    {
        if (!Enum.IsDefined(Mode) || (Topics.Count == 0 && HandlerRoutes.Count == 0) ||
            Topics.Any(x => x.Key == Guid.Empty || string.IsNullOrWhiteSpace(x.Value)) ||
            HandlerRoutes.Any(x => x.Key == Guid.Empty || string.IsNullOrWhiteSpace(x.Value)))
        {
            throw new InvalidOperationException("Configure a valid mode and at least one topic or handler route.");
        }
    }

    private void ValidateLimits()
    {
        if (BatchSize <= 0 || MaximumEnqueueBatchSize <= 0 || MaximumPayloadBytes <= 0 ||
            MaximumAttempts <= 0 || FreshBatchesBeforeRetry <= 0 || CleanupBatchSize <= 0 || MaxDegreeOfParallelism is <= 0 || ConfirmationRetryAttempts <= 0 || CleanupBatchesPerCycle <= 0)
        {
            throw new InvalidOperationException("Batch, payload and attempt limits must be positive.");
        }
    }

    private void ValidateDurations()
    {
        if (PollInterval <= TimeSpan.Zero || PublishTimeout <= TimeSpan.Zero ||
            ConfirmationTimeout <= TimeSpan.Zero || LeaseDuration <= ConfirmationTimeout || (!EnableLeaseRenewal && LeaseDuration - PublishTimeout <= ConfirmationTimeout) || InitialRetryDelay <= TimeSpan.Zero ||
            MaximumRetryDelay < InitialRetryDelay || ProcessedRetention <= TimeSpan.Zero ||
            CleanupInterval <= TimeSpan.Zero)
        {
            throw new InvalidOperationException("Durations must be positive and the lease must exceed the publication timeout.");
        }
    }

    private void ValidateExecution()
    {
        if (HandlerRoutes.Count > 0 && (HandlerTimeout <= TimeSpan.Zero || (!EnableLeaseRenewal && LeaseDuration - HandlerTimeout <= ConfirmationTimeout)))
            throw new InvalidOperationException("HandlerTimeout must be positive and shorter than LeaseDuration when renewal is disabled.");

        var renewal = EnableLeaseRenewal ? LeaseRenewalInterval ?? LeaseDuration / 3 : TimeSpan.Zero;

        if (ClockSkewTolerance < TimeSpan.Zero || (EnableLeaseRenewal && renewal <= TimeSpan.Zero) ||
            renewal + ConfirmationTimeout + ClockSkewTolerance * 2 >= LeaseDuration ||
            ShutdownDrainTimeout <= TimeSpan.Zero || InfrastructureBackoffMax < PollInterval ||
            IdlePollMax is { } idle && idle < PollInterval)
            throw new InvalidOperationException("Configure positive drain and renewal budgets, sufficient lease margin, and polling/backoff ceilings no smaller than PollInterval.");
    }
}
