using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using MVFC.Outbox.Aggregates;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Handlers;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Processing.Execution;
using MVFC.Outbox.Publishing;
using MVFC.Outbox.Transport;

namespace MVFC.Outbox.Extensions;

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

        var options = LoadOptions(configuration);

        var aggregates = new AggregateRegistry();

        var builder = new OutboxBuilder(services, options, aggregates);

        configure(builder);
        options.Validate();

        if (!builder.HasPersistence)
        {
            throw new InvalidOperationException("Configure an Outbox persistence provider.");
        }

        if (options.Mode == OutboxMode.ConsumerProducer && !builder.SupportsExecution)
        {
            throw new InvalidOperationException("ConsumerProducer requires IOutboxExecutionPersistence for lease renewal and confirmation recovery.");
        }

        if (options.Mode == OutboxMode.ConsumerProducer &&
            !services.Any(x => x.ServiceType == typeof(IOutboxTransport)) && builder.Handlers.Count == 0)
        {
            throw new InvalidOperationException("Configure a transport or a handler for ConsumerProducer mode.");
        }

        return RegisterServices(builder, aggregates);
    }

    private static IServiceCollection RegisterServices(OutboxBuilder builder, AggregateRegistry aggregates)
    {
        var services = builder.Services;

        services.AddSingleton(builder.Options);
        services.AddLogging();
        services.AddSingleton(aggregates);
        services.TryAddSingleton<TimeProvider>(TimeProvider.System);
        services.TryAddSingleton<Random>(Random.Shared);
        services.AddScoped<IOutboxPublisher, OutboxPublisher>();

        RegisterProcessingServices(builder);
        RegisterBackgroundServices(builder);

        return services;
    }

    private static void RegisterProcessingServices(OutboxBuilder builder)
    {
        var services = builder.Services;

        services.AddSingleton(provider => new OutboxHandlerRegistry(provider.GetRequiredService<IServiceScopeFactory>(), builder.Handlers,
            provider.GetRequiredService<ILogger<OutboxHandlerRegistry>>()));

        services.AddScoped(CreateDispatcher);
        services.AddScoped<OutboxAdministration>();
        services.AddSingleton<RetryDelay>();
    }

    private static OutboxDispatcher CreateDispatcher(IServiceProvider provider)
    {
        var persistence = provider.GetRequiredService<IOutboxPersistence>() as IOutboxExecutionPersistence
            ?? throw new InvalidOperationException("Dispatch requires IOutboxExecutionPersistence. Configure an execution persistence provider.");

        var options = provider.GetRequiredService<OutboxOptions>();

        var clock = provider.GetRequiredService<TimeProvider>();

        var retryDelay = provider.GetRequiredService<RetryDelay>();

        var logger = provider.GetRequiredService<ILogger<OutboxDispatcher>>();

        var scopes = provider.GetRequiredService<IServiceScopeFactory>();

        var context = new ProcessingContext(options, clock, retryDelay, logger, scopes);

        return new OutboxDispatcher(persistence, context);
    }

    private static void RegisterBackgroundServices(OutboxBuilder builder)
    {
        if (builder.Options.Mode == OutboxMode.ConsumerProducer)
            builder.Services.AddHostedService<OutboxWorker>();

        if (builder.Options.BacklogSamplingInterval is not null)
            builder.Services.AddHostedService<OutboxBacklogMonitor>();
    }

    private static OutboxOptions LoadOptions(IConfiguration configuration)
    {
        var options = new OutboxOptions();

        var section = configuration.GetSection("Outbox");

        OutboxConfiguration.Validate(section);
        section.Bind(options);

        LoadDestinations(configuration.GetSection("Outbox:Topics"), options.Topics, "topic");
        LoadDestinations(configuration.GetSection("Outbox:HandlerRoutes"), options.HandlerRoutes, "handler route");

        return options;
    }

    private static void LoadDestinations(IConfigurationSection configuration, IDictionary<Guid, string> destinations, string kind)
    {
        foreach (var destination in configuration.GetChildren())
        {
            if (!Guid.TryParse(destination.Key, out var id))
                throw new ArgumentException($"Each Outbox {kind} key must be a GUID.", nameof(configuration));

            destinations.Add(id, destination.Value ?? "");
        }
    }
}
