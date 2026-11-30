using MVFC.Outbox.Configuration;

namespace MVFC.Outbox.Processing;

/// <summary>Bounded exponential backoff with jitter between 50% and 100% of the capped delay.</summary>
public sealed class RetryDelay(OutboxOptions options, Random random)
{
    public TimeSpan ForAttempt(int attempt)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(attempt);

        var capped = Math.Min(options.MaximumRetryDelay.TotalMilliseconds,
            options.InitialRetryDelay.TotalMilliseconds * Math.Pow(2, Math.Min(attempt - 1, 30)));

        return TimeSpan.FromMilliseconds(capped * (0.5 + (random.NextDouble() * 0.5)));
    }
}
