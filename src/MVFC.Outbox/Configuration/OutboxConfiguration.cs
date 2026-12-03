using Microsoft.Extensions.Configuration;

namespace MVFC.Outbox.Configuration;

/// <summary>Checks advanced overrides before binding legacy and nested configuration to shared values.</summary>
internal static class OutboxConfiguration
{
    private static readonly Dictionary<string, Func<OutboxAdvancedOptions, object?>> _values =
        new Dictionary<string, Func<OutboxAdvancedOptions, object?>>(StringComparer.OrdinalIgnoreCase)
        {
            [nameof(OutboxAdvancedOptions.BatchSize)] = options => options.BatchSize,
            [nameof(OutboxAdvancedOptions.EnableLeaseRenewal)] = options => options.EnableLeaseRenewal,
            [nameof(OutboxAdvancedOptions.LeaseRenewalInterval)] = options => options.LeaseRenewalInterval,
            [nameof(OutboxAdvancedOptions.ClockSkewTolerance)] = options => options.ClockSkewTolerance,
            [nameof(OutboxAdvancedOptions.ConfirmationRetryAttempts)] = options => options.ConfirmationRetryAttempts,
            [nameof(OutboxAdvancedOptions.ShutdownDrainTimeout)] = options => options.ShutdownDrainTimeout,
            [nameof(OutboxAdvancedOptions.InfrastructureBackoffMax)] = options => options.InfrastructureBackoffMax,
            [nameof(OutboxAdvancedOptions.IdlePollMax)] = options => options.IdlePollMax,
            [nameof(OutboxAdvancedOptions.CleanupBatchesPerCycle)] = options => options.CleanupBatchesPerCycle,
            [nameof(OutboxAdvancedOptions.ConfirmationTimeout)] = options => options.ConfirmationTimeout,
            [nameof(OutboxAdvancedOptions.BacklogSamplingInterval)] = options => options.BacklogSamplingInterval,
            [nameof(OutboxAdvancedOptions.MaximumEnqueueBatchSize)] = options => options.MaximumEnqueueBatchSize,
            [nameof(OutboxAdvancedOptions.MaximumPayloadBytes)] = options => options.MaximumPayloadBytes,
            [nameof(OutboxAdvancedOptions.FreshBatchesBeforeRetry)] = options => options.FreshBatchesBeforeRetry,
            [nameof(OutboxAdvancedOptions.PollInterval)] = options => options.PollInterval,
            [nameof(OutboxAdvancedOptions.LeaseDuration)] = options => options.LeaseDuration,
            [nameof(OutboxAdvancedOptions.CleanupInterval)] = options => options.CleanupInterval,
            [nameof(OutboxAdvancedOptions.CleanupBatchSize)] = options => options.CleanupBatchSize
        };

    internal static void Validate(IConfigurationSection section)
    {
        var advancedSection = section.GetSection(nameof(OutboxOptions.Advanced));

        if (advancedSection.Value is not null)
        {
            throw new InvalidOperationException("Outbox:Advanced must contain named settings.");
        }

        var legacy = new OutboxAdvancedOptions();

        var advanced = new OutboxAdvancedOptions();

        section.Bind(legacy);
        advancedSection.Bind(advanced);

        foreach (var key in advancedSection.GetChildren().Select(setting => setting.Key))
        {
            if (!_values.TryGetValue(key, out var value))
            {
                throw new InvalidOperationException($"Unknown advanced Outbox setting: {key}.");
            }

            if (section[key] is not null && !Equals(value(legacy), value(advanced)))
            {
                throw new InvalidOperationException($"Conflicting Outbox:{key} and Outbox:Advanced:{key} settings.");
            }
        }
    }
}
