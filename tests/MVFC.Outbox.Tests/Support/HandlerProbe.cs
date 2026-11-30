using MVFC.Outbox.Handlers;
using System.Collections.Concurrent;

namespace MVFC.Outbox.Tests.Support;

public sealed class HandlerProbe
{
    public bool ThrowOnDispose { get; set; }
    public ConcurrentBag<OutboxHandlerContext<TestOrder>> Calls { get; } = [];
    public ConcurrentBag<Guid> Scopes { get; } = [];
    public ConcurrentBag<Guid> DisposedScopes { get; } = [];
    public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public Func<OutboxHandlerContext<TestOrder>, CancellationToken, ValueTask> Behavior
    {
        get; set;
    } =
        (_, _) => ValueTask.CompletedTask;
}
