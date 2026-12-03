namespace MVFC.Outbox.Configuration;

/// <summary>Optional overrides for leases, persistence recovery, polling, publication limits and maintenance.</summary>
public sealed class OutboxAdvancedOptions
{
    /// <summary>Maximum messages reserved across all processing windows in one dispatch cycle. Defaults to 100; must be positive.</summary>
    public int BatchSize { get; set; } = 100;

    /// <summary>Automatic lease renewal during execution and confirmation. Defaults to true; disabling it bounds execution to the existing lease.</summary>
    public bool EnableLeaseRenewal { get; set; } = true;

    /// <summary>Heartbeat interval, ignored when renewal is disabled. Null uses one third of LeaseDuration; when enabled, must be positive and leave room for confirmation and clock skew.</summary>
    public TimeSpan? LeaseRenewalInterval { get; set; }

    /// <summary>Maximum supported relative UTC clock difference between replicas. Defaults to zero, requiring synchronized clocks; no absolute protection is claimed outside this bound.</summary>
    public TimeSpan ClockSkewTolerance { get; set; } = TimeSpan.Zero;

    /// <summary>Maximum persistence attempts for a definitive result and transient renewal recovery, without executing the message again. Defaults to 3.</summary>
    public int ConfirmationRetryAttempts { get; set; } = 3;

    /// <summary>Maximum time allowed for confirmation and renewal after admission stops. Defaults to 20 seconds; configure host and orchestrator shutdown budgets above this value.</summary>
    public TimeSpan ShutdownDrainTimeout { get; set; } = TimeSpan.FromSeconds(20);

    /// <summary>Ceiling for infrastructure backoff. Defaults to 30 seconds; must be at least PollInterval.</summary>
    public TimeSpan InfrastructureBackoffMax { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Optional ceiling for idle polling. Null preserves fixed polling; must be at least PollInterval when configured.</summary>
    public TimeSpan? IdlePollMax { get; set; }

    /// <summary>Maximum cleanup batches per worker cycle. Defaults to 1; SQL applications can increase this without changing retention.</summary>
    public int CleanupBatchesPerCycle { get; set; } = 1;

    /// <summary>Cooperative timeout for persisting a result and minimum lease margin reserved for that confirmation. Defaults to 10 seconds; must be positive.</summary>
    public TimeSpan ConfirmationTimeout { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>Interval for collecting backlog snapshots. Defaults to null (disabled); must be positive when set. Enable only one collector per shared database.</summary>
    public TimeSpan? BacklogSamplingInterval { get; set; }

    /// <summary>Maximum messages (entities multiplied by destinations) accepted in one enqueue request. Defaults to 1000; must be positive.</summary>
    public int MaximumEnqueueBatchSize { get; set; } = 1000;

    /// <summary>Maximum UTF-8 JSON payload bytes per message, excluding broker metadata overhead. Defaults to 1,000,000; must be positive.</summary>
    public int MaximumPayloadBytes { get; set; } = 1_000_000;

    /// <summary>Number of fresh-first dispatch cycles before a retry-first cycle. Defaults to 4; must be positive.</summary>
    public int FreshBatchesBeforeRetry { get; set; } = 4;

    /// <summary>Minimum polling delay without progress and base for idle/infrastructure backoff. Healthy cycles with progress continue immediately. Defaults to 1 second; must be positive.</summary>
    public TimeSpan PollInterval { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Optional exclusive reservation duration. Null calculates a duration with a two-minute minimum. Must fit renewal and confirmation margins; without renewal it must also exceed execution timeouts plus ConfirmationTimeout.</summary>
    public TimeSpan? LeaseDuration { get; set; }

    /// <summary>Interval between worker cleanup sweeps for expired processed messages. Defaults to 5 minutes; must be positive.</summary>
    public TimeSpan CleanupInterval { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>Maximum expired processed messages deleted per worker cleanup sweep. Defaults to 1000; must be positive. Does not limit MongoDB native TTL cleanup.</summary>
    public int CleanupBatchSize { get; set; } = 1000;
}
