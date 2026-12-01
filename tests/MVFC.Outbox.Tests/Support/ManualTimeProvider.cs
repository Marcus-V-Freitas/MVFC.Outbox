using System.Threading.Channels;

namespace MVFC.Outbox.Tests.Support;

public sealed class ManualTimeProvider : TimeProvider
{
    private readonly Channel<ManualTimer> _timers = Channel.CreateUnbounded<ManualTimer>();

    public System.Collections.Concurrent.ConcurrentBag<TimeSpan> DueTimes { get; } = [];

    public DateTimeOffset Now { get; set; } = FixedTimeProvider.Initial;

    public override DateTimeOffset GetUtcNow() => Now;

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        DueTimes.Add(dueTime);

        var timer = new ManualTimer(callback, state, dueTime);

        _timers.Writer.TryWrite(timer);

        return timer;
    }

    public ValueTask<ManualTimer> NextTimerAsync(CancellationToken token) => _timers.Reader.ReadAsync(token);
}
