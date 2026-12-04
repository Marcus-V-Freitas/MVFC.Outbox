namespace MVFC.Outbox.Tests.Support;

public sealed class ManualTimer(TimerCallback callback, object? state, TimeSpan dueTime = default) : ITimer
{
    private readonly TimerCallback _callback = callback;

    private readonly object? _state = state;

    public TimeSpan DueTime { get; } = dueTime;

    private bool _disposed;

    public bool Change(TimeSpan dueTime, TimeSpan period) => !_disposed;

    public void Fire()
    {
        if (!_disposed)
            _callback(_state);
    }

    public void Dispose() => _disposed = true;

    public ValueTask DisposeAsync()
    {
        Dispose();

        return ValueTask.CompletedTask;
    }
}
