namespace MVFC.Outbox.Configuration;

public sealed class OutboxOptions
{
    public OutboxMode Mode { get; set; } = OutboxMode.ProducerOnly;

    public IDictionary<Guid, string> Topics { get; set; } = new Dictionary<Guid, string>();

    public IDictionary<Guid, string> HandlerRoutes { get; set; } = new Dictionary<Guid, string>();

    public int BatchSize { get; set; } = 100;

    public int MaximumEnqueueBatchSize { get; set; } = 1000;

    public int MaximumPayloadBytes { get; set; } = 1_000_000;

    public int MaximumAttempts { get; set; } = 10;

    public int FreshBatchesBeforeRetry { get; set; } = 4;

    public TimeSpan PollInterval { get; set; } = TimeSpan.FromSeconds(1);

    public TimeSpan LeaseDuration { get; set; } = TimeSpan.FromMinutes(2);

    public TimeSpan PublishTimeout { get; set; } = TimeSpan.FromSeconds(30);

    public TimeSpan HandlerTimeout { get; set; } = TimeSpan.FromSeconds(30);

    public TimeSpan InitialRetryDelay { get; set; } = TimeSpan.FromSeconds(5);

    public TimeSpan MaximumRetryDelay { get; set; } = TimeSpan.FromMinutes(15);

    public TimeSpan ProcessedRetention { get; set; } = TimeSpan.FromDays(7);

    public TimeSpan CleanupInterval { get; set; } = TimeSpan.FromMinutes(5);

    public int CleanupBatchSize { get; set; } = 1000;

    public void Validate()
    {
        if (!Enum.IsDefined(Mode) || (Topics.Count == 0 && HandlerRoutes.Count == 0) ||
            Topics.Any(x => x.Key == Guid.Empty || string.IsNullOrWhiteSpace(x.Value)) ||
            HandlerRoutes.Any(x => x.Key == Guid.Empty || string.IsNullOrWhiteSpace(x.Value)))
        {
            throw new InvalidOperationException("Configure a valid mode and at least one topic or handler route.");
        }

        if (BatchSize <= 0 || MaximumEnqueueBatchSize <= 0 || MaximumPayloadBytes <= 0 ||
            MaximumAttempts <= 0 || FreshBatchesBeforeRetry <= 0 || CleanupBatchSize <= 0)
        {
            throw new InvalidOperationException("Batch, payload and attempt limits must be positive.");
        }

        if (PollInterval <= TimeSpan.Zero || PublishTimeout <= TimeSpan.Zero ||
            LeaseDuration <= PublishTimeout || InitialRetryDelay <= TimeSpan.Zero ||
            MaximumRetryDelay < InitialRetryDelay || ProcessedRetention <= TimeSpan.Zero ||
            CleanupInterval <= TimeSpan.Zero)
        {
            throw new InvalidOperationException("Durations must be positive and the lease must exceed the publication timeout.");
        }

        if (HandlerRoutes.Count > 0 && (HandlerTimeout <= TimeSpan.Zero || LeaseDuration <= HandlerTimeout))
        {
            throw new InvalidOperationException("HandlerTimeout must be positive and shorter than LeaseDuration.");
        }
    }
}
