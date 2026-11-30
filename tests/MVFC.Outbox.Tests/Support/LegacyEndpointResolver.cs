using MVFC.Outbox.Wolverine;

namespace MVFC.Outbox.Tests.Support;

public sealed class LegacyEndpointResolver : IOutboxEndpointResolver
{
    public Uri Resolve(string topic) => new($"local://{topic}");
}
