namespace MVFC.Outbox.Configuration;

/// <summary>Calculates a lease with execution, confirmation and relative-clock margins.</summary>
internal static class OutboxTiming
{
    internal static TimeSpan CalculateLease(OutboxOptions options)
    {
        try
        {
            var execution = options.HandlerRoutes.Count > 0 && options.HandlerTimeout > options.PublishTimeout
                ? options.HandlerTimeout
                : options.PublishTimeout;

            var margin = options.ConfirmationTimeout + options.ClockSkewTolerance * 2;

            var duration = (execution + margin) * 2;

            if (options.EnableLeaseRenewal && options.LeaseRenewalInterval is { } interval)
            {
                var renewalBudget = interval + margin + options.ConfirmationTimeout;

                if (renewalBudget > duration)
                {
                    duration = renewalBudget;
                }
            }

            return duration > TimeSpan.FromMinutes(2) ? duration : TimeSpan.FromMinutes(2);
        }
        catch (OverflowException exception)
        {
            throw new InvalidOperationException("Execution and persistence budgets exceed the supported lease duration.", exception);
        }
    }
}
