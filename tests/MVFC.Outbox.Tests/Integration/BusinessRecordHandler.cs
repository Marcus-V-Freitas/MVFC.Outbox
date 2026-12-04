using MVFC.Outbox.Handlers;

namespace MVFC.Outbox.Tests.Integration;

public sealed class BusinessRecordHandler(BusinessHandlerProbe probe) : IOutboxHandler<BusinessRecord>
{
    private readonly BusinessHandlerProbe _probe = probe;

    public ValueTask HandleAsync(OutboxHandlerContext<BusinessRecord> context, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        _probe.Calls.Add(context);

        return ValueTask.CompletedTask;
    }
}
