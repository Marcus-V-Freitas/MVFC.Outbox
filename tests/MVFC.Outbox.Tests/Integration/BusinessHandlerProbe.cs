using MVFC.Outbox.Handlers;
using System.Collections.Concurrent;

namespace MVFC.Outbox.Tests.Integration;

public sealed class BusinessHandlerProbe
{
    public ConcurrentBag<OutboxHandlerContext<BusinessRecord>> Calls { get; } = [];
}
