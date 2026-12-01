namespace MVFC.Outbox.Tests.Support;

public sealed class SignalingTextWriter : StringWriter
{
    public TaskCompletionSource Started { get; } = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

    public override Task WriteLineAsync(string? value)
    {
        if (value?.Contains("worker running.", StringComparison.OrdinalIgnoreCase) == true)
            Started.TrySetResult();

        return base.WriteLineAsync(value);
    }
}
