using MVFC.Outbox.Configuration;
using MVFC.Outbox.Transport;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.Wolverine;
using Wolverine;
using Wolverine.Pubsub;

namespace MVFC.Outbox.GcpPubSub;

public static class GcpPubSubOutboxExtensions
{
    public static OutboxBuilder UseGcpPubSub(this OutboxBuilder builder, Action<GcpPubSubOutboxOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);
        GcpPubSubOutboxOptions options = new();

        configure(options);

        if (string.IsNullOrWhiteSpace(options.ProjectId))
            throw new ArgumentException("Configure a GCP project ID.", nameof(configure));

        if (!Enum.IsDefined(options.EmulatorDetection))
            throw new ArgumentOutOfRangeException(nameof(configure), "Choose a supported emulator detection mode.");

        if (builder.Options.Topics.Values.Any(topic => topic.Contains('/', StringComparison.Ordinal) || string.IsNullOrWhiteSpace(topic)))
            throw new ArgumentException("Configure topic IDs, not resource paths.", nameof(configure));

        builder.Services.AddSingleton(options);
        builder.Services.AddSingleton<IOutboxEndpointResolver, GcpPubSubEndpointResolver>();
        builder.Services.AddSingleton<IWolverineOutboxSender, GcpPubSubOutboxSender>();
        builder.Services.AddScoped<IOutboxTransport, WolverineOutboxTransport>();

        void ConfigureTransport(PubsubTransport transport) => transport.AutoProvision = options.AutoProvision;

        builder.Services.AddWolverine(wolverine =>
        {
            var pubsub = wolverine.UsePubsub(options.ProjectId, ConfigureTransport);
            pubsub.UseEmulatorDetection(options.EmulatorDetection);

            if (options.AutoProvision)
                pubsub.AutoProvision();

            foreach (var topic in builder.Options.Topics.Values.Distinct(StringComparer.Ordinal))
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
        });
        return builder;
    }
}
