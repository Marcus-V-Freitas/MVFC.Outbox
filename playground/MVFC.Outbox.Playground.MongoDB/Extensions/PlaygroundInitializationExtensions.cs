using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.GcpPubSub;
using MVFC.Outbox.GcpPubSub.Extensions;
using MVFC.Outbox.MongoDB;
using MVFC.Outbox.MongoDB.Extensions;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Playground.MongoDB.Models;
using MongoDB.Driver;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;

namespace MVFC.Outbox.Playground.MongoDB.Extensions;

public static class PlaygroundInitializationExtensions
{
    /// <summary>Registers playground services and Outbox configuration; AppHost sets Outbox:Mode to ProducerOnly on the API and ConsumerProducer on the worker.</summary>
    public static WebApplicationBuilder AddPlayground(this WebApplicationBuilder builder, string[] args)
    {
        builder.Configuration
            .AddJsonFile(Path.Combine(AppContext.BaseDirectory, "appsettings.mongo.json"))
            .AddEnvironmentVariables()
            .AddCommandLine(args);

        builder.Services.AddHealthChecks();
        builder.Services.AddOpenApi();
        var telemetry = builder.Services.AddOpenTelemetry()
            .ConfigureResource(resource => resource.AddService(builder.Environment.ApplicationName))
            .WithMetrics(metrics => metrics.AddMeter(OutboxTelemetry.SourceName))
            .WithTracing(traces => traces.AddSource(OutboxTelemetry.SourceName));

        if (!string.IsNullOrWhiteSpace(builder.Configuration["OTEL_EXPORTER_OTLP_ENDPOINT"]))
            telemetry.UseOtlpExporter();

        builder.Services.AddOutbox(builder.Configuration, outbox =>
        {
            var configuration = builder.Configuration;

            outbox.MapAggregate<Order, Guid>(order => order.Id, "order")
                .MapAggregate<Customer, Guid>(customer => customer.Id, "customer")
                .UseMongoDB(options =>
                {
                    options.ConnectionString = configuration.GetConnectionString("Application")!;
                    options.DatabaseName = configuration.GetValue<string>("Outbox:Database")!;
                })
                .Handle<Order, ProcessOrderHandler>()
                .UseGcpPubSub(configuration.GetSection("Outbox:PubSub").Bind);
        });

        return builder;
    }

    /// <summary>Creates playground collections and Outbox indexes for local demos; in production, manage schema provisioning during deployment.</summary>
    public static async Task InitializePlaygroundAsync(this WebApplication app)
    {
        var databaseName = app.Configuration.GetValue<string>("Outbox:Database")!;

        await using (var schema = app.Services.CreateAsyncScope())
        {
            var client = schema.ServiceProvider.GetRequiredService<IMongoClient>();
            var database = client.GetDatabase(databaseName);
            using var cursor = await database.ListCollectionNamesAsync(cancellationToken: app.Lifetime.ApplicationStopping);
            var collections = await cursor.ToListAsync(app.Lifetime.ApplicationStopping);
            foreach (var collection in new[] { "orders", "customers", "handled_messages" })
            {
                if (!collections.Contains(collection))
                {
                    await database.CreateCollectionAsync(collection, cancellationToken: app.Lifetime.ApplicationStopping);
                }
            }

            await schema.ServiceProvider.GetRequiredService<IOutboxSchemaInitializer>().InitializeAsync(app.Lifetime.ApplicationStopping);
        }
    }
}
