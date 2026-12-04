using MVFC.Outbox.Configuration;

namespace MVFC.Outbox.Processing;

/// <summary>Bounded exponential backoff with jitter between 50% and 100% of the capped delay.</summary>
public sealed class RetryDelay(OutboxOptions options, Random random)
{
    private readonly OutboxOptions _options = options;

    private readonly Random _random = random;

    public TimeSpan ForAttempt(int attempt)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(attempt);

        return Calculate(attempt, _options.InitialRetryDelay, _options.MaximumRetryDelay);
    }

    internal TimeSpan ForRecovery(int attempt) =>
        Calculate(attempt, TimeSpan.FromMilliseconds(250), TimeSpan.FromSeconds(2));

    private TimeSpan Calculate(int attempt, TimeSpan initial, TimeSpan maximum)
    {
        var capped = Math.Min(maximum.TotalMilliseconds,
            initial.TotalMilliseconds * Math.Pow(2, Math.Min(attempt - 1, 30)));

        return TimeSpan.FromMilliseconds(capped * (0.5 + (_random.NextDouble() * 0.5)));
    }
}
