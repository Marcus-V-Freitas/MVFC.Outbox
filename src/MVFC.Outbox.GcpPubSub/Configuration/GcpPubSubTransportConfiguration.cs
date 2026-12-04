using System.Text.Json;
using MVFC.Outbox.Configuration;
using Wolverine;
using Wolverine.Pubsub;

namespace MVFC.Outbox.GcpPubSub.Configuration;

internal sealed class GcpPubSubTransportConfiguration(OutboxBuilder builder, GcpPubSubOutboxOptions options)
{
    private readonly OutboxBuilder _builder = builder;

    private readonly GcpPubSubOutboxOptions _options = options;

    internal void Configure(WolverineOptions wolverine)
    {
        void ConfigureTransport(PubsubTransport transport) => transport.AutoProvision = _options.AutoProvision;

        var pubsub = wolverine.UsePubsub(_options.ProjectId, ConfigureTransport);

        pubsub.UseEmulatorDetection(_options.EmulatorDetection);

        if (_options.AutoProvision)
            pubsub.AutoProvision();

        ConfigureTopics(wolverine);
    }

    private void ConfigureTopics(WolverineOptions wolverine)
    {
        foreach (var topic in _builder.Options.Topics.Values.Distinct(StringComparer.Ordinal))
        {
            wolverine.PublishMessage<JsonElement>()
                     .ToPubsubTopic(topic)
                     .UseInterop((_, mapper) => mapper.MapOutgoingProperty(envelope => envelope.Headers,
                         (envelope, outgoing) =>
                         {
                             foreach (var header in envelope.Headers)
                                 outgoing.Attributes[header.Key] = header.Value;
                         }))
                     .SendInline();
        }
    }
}
