using System.Collections.Concurrent;

namespace MVFC.Outbox.Tests.Support;

public sealed class ExecutionProbe
{
    public Func<string, Guid, CancellationToken, Task>? Before { get; set; }

    public Func<string, Guid, CancellationToken, Task>? After { get; set; }

    public ConcurrentQueue<string> Calls { get; } = new ConcurrentQueue<string>();
}
