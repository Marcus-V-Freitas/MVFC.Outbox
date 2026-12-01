using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using MongoDB.Driver;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Persistence;

namespace MVFC.Outbox.MongoDB.Extensions;

public static class MongoOutboxExtensions
{
    /// <summary>Registers only persistence services for schema initialization; no worker is started.</summary>
    public static IServiceCollection AddMongoDBOutboxSchema(this IServiceCollection services, Action<MongoOutboxOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);

        var builder = new OutboxBuilder(services, new OutboxOptions(), new Aggregates.AggregateRegistry());

        builder.UseMongoDB(configure);

        return services;
    }

    public static OutboxBuilder UseMongoDB(this OutboxBuilder builder, Action<MongoOutboxOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);

        var options = new MongoOutboxOptions();

        configure(options);

        AddMongoOutboxServices(builder, options);
        builder.Services.AddScoped<MongoOutboxSession>();

        return builder.UsePersistence<MongoOutboxPersistence>();
    }

    public static void AddMongoOutboxServices(OutboxBuilder builder, MongoOutboxOptions options)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(options);

        options.Validate();

        MongoOutboxSerialization.Register();

        builder.Services.AddSingleton(options);
        builder.Services.TryAddSingleton<IMongoClient>(_ => new MongoClient(options.ConnectionString));
        builder.Services.AddScoped<IOutboxSchemaInitializer, MongoOutboxSchemaInitializer>();
    }
}
