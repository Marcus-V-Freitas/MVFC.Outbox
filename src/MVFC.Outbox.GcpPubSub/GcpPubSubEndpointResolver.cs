using MVFC.Outbox.Wolverine;
using Wolverine.Pubsub;

namespace MVFC.Outbox.GcpPubSub;

public sealed class GcpPubSubEndpointResolver(GcpPubSubOutboxOptions options) : IOutboxEndpointResolver
{
    public Uri Resolve(string topic) =>
        Resolve(topic, projectId: null);

    public Uri Resolve(string topic, string? projectId) =>
        GcpPubsubEndpointUri.Topic(projectId ?? options.ProjectId, topic);
}
