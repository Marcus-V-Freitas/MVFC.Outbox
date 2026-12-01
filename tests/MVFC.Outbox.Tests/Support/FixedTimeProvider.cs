namespace MVFC.Outbox.Tests.Support;

public sealed class FixedTimeProvider : TimeProvider
{
    public static readonly DateTimeOffset Initial = new DateTimeOffset(2026, 11, 29, 12, 0, 0, TimeSpan.Zero);

    public DateTimeOffset Now { get; set; } = Initial;

    public override DateTimeOffset GetUtcNow() => Now;
}
