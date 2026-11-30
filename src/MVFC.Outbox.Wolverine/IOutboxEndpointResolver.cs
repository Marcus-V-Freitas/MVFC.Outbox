namespace MVFC.Outbox.Wolverine;

public interface IOutboxEndpointResolver
{
    Uri Resolve(string topic);

    Uri Resolve(string topic, string? projectId) => projectId is null
        ? Resolve(topic)
        : throw new NotSupportedException("This endpoint resolver does not support per-publication project overrides.");
}
