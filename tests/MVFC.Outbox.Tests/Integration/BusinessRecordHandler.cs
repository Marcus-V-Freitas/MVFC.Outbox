using MVFC.Outbox.Handlers;

namespace MVFC.Outbox.Tests.Integration;

public sealed class BusinessRecordHandler(BusinessHandlerProbe probe) : IOutboxHandler<BusinessRecord>
{
    public ValueTask HandleAsync(OutboxHandlerContext<BusinessRecord> context, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        probe.Calls.Add(context);

        return ValueTask.CompletedTask;
    }
}
