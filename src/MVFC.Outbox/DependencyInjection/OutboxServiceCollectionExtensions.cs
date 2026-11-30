using MVFC.Outbox.Aggregates;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Handlers;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Publishing;
using MVFC.Outbox.Transport;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;

namespace MVFC.Outbox.DependencyInjection;

public static class OutboxServiceCollectionExtensions
{
    public static IServiceCollection AddOutbox(
        this IServiceCollection services, IConfiguration configuration, Action<OutboxBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);
        ArgumentNullException.ThrowIfNull(configure);

        if (services.Any(x => x.ServiceType == typeof(OutboxOptions)))
            throw new InvalidOperationException("AddOutbox must only be called once.");

        OutboxOptions options = LoadOptions(configuration);

        AggregateRegistry aggregates = new();
        OutboxBuilder builder = new(services, options, aggregates);
        configure(builder);
        options.Validate();

        if (!builder.HasStore)
        {
            throw new InvalidOperationException("Configure an Outbox persistence provider.");
        }

        if (options.Mode == OutboxMode.ConsumerProducer &&
            !services.Any(x => x.ServiceType == typeof(IOutboxTransport)) && builder.Handlers.Count == 0)
        {
            throw new InvalidOperationException("Configure a transport or a handler for ConsumerProducer mode.");
        }

        return RegisterServices(services, options, aggregates, builder);
    }

    private static IServiceCollection RegisterServices(
        IServiceCollection services, OutboxOptions options, AggregateRegistry aggregates, OutboxBuilder builder)
    {
        services.AddSingleton(options);
        services.AddLogging();
        services.AddSingleton(aggregates);
        services.TryAddSingleton<TimeProvider>(TimeProvider.System);
        services.TryAddSingleton<Random>(Random.Shared);
        services.AddScoped<IOutboxPublisher, OutboxPublisher>();
        services.AddSingleton(provider => new OutboxHandlerRegistry(provider.GetRequiredService<IServiceScopeFactory>(), builder.Handlers,
            provider.GetRequiredService<ILogger<OutboxHandlerRegistry>>()));

        services.AddScoped(provider => new OutboxDispatcher(
            provider.GetRequiredService<IOutboxStore>(),
            transport: null,
            provider.GetRequiredService<OutboxOptions>(),
            provider.GetRequiredService<TimeProvider>(),
            provider.GetRequiredService<RetryDelay>(),
            provider.GetRequiredService<ILogger<OutboxDispatcher>>(),
            provider.GetRequiredService<OutboxHandlerRegistry>(),
            provider.GetRequiredService<IServiceScopeFactory>()));
        services.AddScoped<OutboxAdministration>();
        services.AddSingleton<RetryDelay>();

        if (options.Mode == OutboxMode.ConsumerProducer)
            services.AddHostedService<OutboxWorker>();

        if (options.BacklogSamplingInterval is not null)
            services.AddHostedService<OutboxBacklogMonitor>();

        return services;
    }

    private static OutboxOptions LoadOptions(IConfiguration configuration)
    {
        OutboxOptions options = new();
        configuration.GetSection("Outbox").Bind(options);

        foreach (var topic in configuration.GetSection("Outbox:Topics").GetChildren())
        {
            if (!Guid.TryParse(topic.Key, out var topicId))
                throw new ArgumentException("Each Outbox topic key must be a GUID.", nameof(configuration));

            options.Topics.Add(topicId, topic.Value ?? "");
        }

        foreach (var route in configuration.GetSection("Outbox:HandlerRoutes").GetChildren())
        {
            if (!Guid.TryParse(route.Key, out var routeId))
                throw new ArgumentException("Each Outbox handler route key must be a GUID.", nameof(configuration));

            options.HandlerRoutes.Add(routeId, route.Value ?? "");
        }

        return options;
    }
}
