using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.GcpPubSub.Configuration;
using MVFC.Outbox.Transport;
using MVFC.Outbox.Wolverine;
using Wolverine;

namespace MVFC.Outbox.GcpPubSub.Extensions;

public static class GcpPubSubOutboxExtensions
{
    public static OutboxBuilder UseGcpPubSub(this OutboxBuilder builder, Action<GcpPubSubOutboxOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        var options = CreateOptions(builder, configure);

        RegisterServices(builder.Services, options);

        var transport = new GcpPubSubTransportConfiguration(builder, options);

        builder.Services.AddWolverine(transport.Configure);

        return builder;
    }

    private static GcpPubSubOutboxOptions CreateOptions(OutboxBuilder builder, Action<GcpPubSubOutboxOptions> configure)
    {
        var options = new GcpPubSubOutboxOptions();

        configure(options);

        if (string.IsNullOrWhiteSpace(options.ProjectId))
            throw new ArgumentException("Configure a GCP project ID.", nameof(configure));

        if (!Enum.IsDefined(options.EmulatorDetection))
            throw new ArgumentOutOfRangeException(nameof(configure), "Choose a supported emulator detection mode.");

        if (builder.Options.Topics.Values.Any(topic => topic.Contains('/', StringComparison.Ordinal) || string.IsNullOrWhiteSpace(topic)))
            throw new ArgumentException("Configure topic IDs, not resource paths.", nameof(configure));

        return options;
    }

    private static void RegisterServices(IServiceCollection services, GcpPubSubOutboxOptions options)
    {
        services.AddSingleton(options);
        services.AddSingleton<IOutboxEndpointResolver, GcpPubSubEndpointResolver>();
        services.AddSingleton<IWolverineOutboxSender, GcpPubSubOutboxSender>();
        services.AddScoped<IOutboxTransport, WolverineOutboxTransport>();
    }
}
