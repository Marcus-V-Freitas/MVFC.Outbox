using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.GcpPubSub;
using MVFC.Outbox.GcpPubSub.Extensions;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Playground.PostgreSql.Models;
using MVFC.Outbox.PostgreSql;
using MVFC.Outbox.PostgreSql.Extensions;
using Microsoft.EntityFrameworkCore;
using OpenTelemetry;
using OpenTelemetry.Resources;

namespace MVFC.Outbox.Playground.PostgreSql.Extensions;

public static class PlaygroundInitializationExtensions
{
    /// <summary>Registers playground services and Outbox configuration; AppHost sets Outbox:Mode to ProducerOnly on the API and ConsumerProducer on the worker.</summary>
    public static WebApplicationBuilder AddPlayground(this WebApplicationBuilder builder, string[] args)
    {
        builder.Configuration
            .AddJsonFile(Path.Combine(AppContext.BaseDirectory, "appsettings.postgres.json"))
            .AddEnvironmentVariables()
            .AddCommandLine(args);

        var connection = builder.Configuration.GetConnectionString("Application")!;
        builder.Services.AddDbContext<ApplicationDbContext>(options => options.UseNpgsql(connection));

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

            outbox.MapAggregate<Order, Guid>(order => order.Id, "order")
                .MapAggregate<Customer, Guid>(customer => customer.Id, "customer")
                .UsePostgreSql<ApplicationDbContext>(connection)
                .Handle<Order, ProcessOrderHandler>()
                .UseGcpPubSub(builder.Configuration.GetSection("Outbox:PubSub").Bind);
        });

        return builder;
    }

    public static async Task InitializePlaygroundAsync(this WebApplication app)
    {
        await using var schema = app.Services.CreateAsyncScope();

        await schema.ServiceProvider.GetRequiredService<ApplicationDbContext>().Database.EnsureCreatedAsync(app.Lifetime.ApplicationStopping);

        await schema.ServiceProvider.GetRequiredService<IOutboxSchemaInitializer>().InitializeAsync(app.Lifetime.ApplicationStopping);
    }
}
