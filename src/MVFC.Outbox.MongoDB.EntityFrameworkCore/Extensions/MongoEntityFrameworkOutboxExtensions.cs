using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using MongoDB.Driver;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.MongoDB.Extensions;

namespace MVFC.Outbox.MongoDB.EntityFrameworkCore.Extensions;

public static class MongoEntityFrameworkOutboxExtensions
{
    /// <summary>Registers only persistence services for schema initialization; no worker is started.</summary>
    public static IServiceCollection AddMongoDBEntityFrameworkOutboxSchema(this IServiceCollection services, Action<MongoOutboxOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);

        var builder = new OutboxBuilder(services, new OutboxOptions(), new Aggregates.AggregateRegistry());

        builder.UseMongoDBEntityFramework(configure);

        return services;
    }

    public static OutboxBuilder UseMongoDBEntityFramework(this OutboxBuilder builder, Action<MongoOutboxOptions> configure) =>
        builder.UseMongoDBEntityFramework<MongoOutboxDbContext>(configure);

    public static OutboxBuilder UseMongoDBEntityFramework<TContext>(
        this OutboxBuilder builder, Action<MongoOutboxOptions> configure) where TContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new MongoOutboxOptions();

        configure(options);

        MongoOutboxExtensions.AddMongoOutboxServices(builder, options);
        builder.Services.AddDbContext<MongoOutboxDbContext>((services, db) => db.UseMongoDB(services.GetRequiredService<IMongoClient>(), options.DatabaseName));

        return builder.UsePersistence<EntityFrameworkOutboxPersistence<TContext>>();
    }
}
