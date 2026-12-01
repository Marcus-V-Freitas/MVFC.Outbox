namespace MVFC.Outbox.Tests.Support;

public sealed class ManualTimer(TimerCallback callback, object? state, TimeSpan dueTime = default) : ITimer
{
    public TimeSpan DueTime { get; } = dueTime;

    private bool _disposed;

    public bool Change(TimeSpan dueTime, TimeSpan period) => !_disposed;

    public void Fire()
    {
        if (!_disposed)
            callback(state);
    }

    public void Dispose() => _disposed = true;

    public ValueTask DisposeAsync()
    {
        Dispose();

        return ValueTask.CompletedTask;
    }
}
