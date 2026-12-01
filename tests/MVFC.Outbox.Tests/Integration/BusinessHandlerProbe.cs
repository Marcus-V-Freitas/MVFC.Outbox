using System.Collections.Concurrent;
using MVFC.Outbox.Handlers;

namespace MVFC.Outbox.Tests.Integration;

public sealed class BusinessHandlerProbe
{
    public ConcurrentBag<OutboxHandlerContext<BusinessRecord>> Calls { get; } = [];
}
