using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.GcpPubSub;
using MVFC.Outbox.GcpPubSub.Extensions;
using MVFC.Outbox.MongoDB.EntityFrameworkCore;
using MVFC.Outbox.MongoDB.EntityFrameworkCore.Extensions;
using MVFC.Outbox.MongoDB.Extensions;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore.Models;
using Microsoft.EntityFrameworkCore;
using MongoDB.EntityFrameworkCore;
using MongoDB.EntityFrameworkCore.Metadata;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;

namespace MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore.Extensions;

public static class PlaygroundInitializationExtensions
{
    public static WebApplicationBuilder AddPlayground(this WebApplicationBuilder builder, string[] args)
    {
        builder.Configuration
            .AddJsonFile(Path.Combine(AppContext.BaseDirectory, "appsettings.mongoef.json"))
            .AddEnvironmentVariables()
            .AddCommandLine(args);

        var connection = builder.Configuration.GetConnectionString("Application")!;
        var databaseName = builder.Configuration.GetValue<string>("Outbox:Database")!;
        builder.Services.AddDbContext<ApplicationDbContext>(options => options.UseMongoDB(connection, databaseName));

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
                  .UseMongoDBEntityFramework<ApplicationDbContext>(options =>
                  {
                      options.ConnectionString = configuration.GetConnectionString("Application")!;
                      options.DatabaseName = configuration.GetValue<string>("Outbox:Database")!;
                  })
                .Handle<Order, ProcessOrderHandler>()
                .UseGcpPubSub(configuration.GetSection("Outbox:PubSub").Bind);
        });

        return builder;
    }

    public static async Task InitializePlaygroundAsync(this WebApplication app)
    {
        await using var schema = app.Services.CreateAsyncScope();

        await schema.ServiceProvider.GetRequiredService<ApplicationDbContext>().Database.EnsureCreatedAsync(new MongoDatabaseCreationOptions(CreateMissingIndexes: false), app.Lifetime.ApplicationStopping);

        await schema.ServiceProvider.GetRequiredService<IOutboxSchemaInitializer>().InitializeAsync(app.Lifetime.ApplicationStopping);
    }
}
