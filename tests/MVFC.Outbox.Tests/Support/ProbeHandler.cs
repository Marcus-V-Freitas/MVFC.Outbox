using MVFC.Outbox.Handlers;

namespace MVFC.Outbox.Tests.Support;

public sealed class ProbeHandler(HandlerProbe probe, HandlerDependency dependency) : IOutboxHandler<TestOrder>
{
    private readonly HandlerProbe _probe = probe;

    private readonly HandlerDependency _dependency = dependency;

    public ValueTask HandleAsync(OutboxHandlerContext<TestOrder> context, CancellationToken cancellationToken)
    {
        _probe.Calls.Add(context);
        _probe.Scopes.Add(_dependency.Id);
        _probe.Entered.TrySetResult();

        return _probe.Behavior(context, cancellationToken);
    }
}
