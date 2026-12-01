using MVFC.Outbox.Handlers;

namespace MVFC.Outbox.Tests.Support;

public sealed class ProbeHandler(HandlerProbe probe, HandlerDependency dependency) : IOutboxHandler<TestOrder>
{
    public ValueTask HandleAsync(OutboxHandlerContext<TestOrder> context, CancellationToken cancellationToken)
    {
        probe.Calls.Add(context);
        probe.Scopes.Add(dependency.Id);
        probe.Entered.TrySetResult();

        return probe.Behavior(context, cancellationToken);
    }
}
