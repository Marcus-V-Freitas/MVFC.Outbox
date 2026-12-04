using MVFC.Outbox.Wolverine;
using Wolverine.Pubsub;

namespace MVFC.Outbox.GcpPubSub;

public sealed class GcpPubSubEndpointResolver(GcpPubSubOutboxOptions options) : IOutboxEndpointResolver
{
    private readonly GcpPubSubOutboxOptions _options = options;

    public Uri Resolve(string topic) =>
        Resolve(topic, projectId: null);

    public Uri Resolve(string topic, string? projectId) =>
        GcpPubsubEndpointUri.Topic(projectId ?? _options.ProjectId, topic);
}
