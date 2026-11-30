using MVFC.Outbox.Configuration;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using MongoDB.Driver;
using MVFC.Outbox.EntityFrameworkCore;

namespace MVFC.Outbox.MongoDB.EntityFrameworkCore;

public static class MongoEntityFrameworkOutboxExtensions
{
    /// <summary>Registers only persistence services for schema initialization; no worker is started.</summary>
    public static IServiceCollection AddMongoDBEntityFrameworkOutboxSchema(this IServiceCollection services, Action<MongoOutboxOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        OutboxBuilder builder = new(services, new(), new());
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

        MongoOutboxOptions options = new();
        configure(options);

        MongoOutboxExtensions.AddMongoOutboxServices(builder, options);
        builder.Services.AddDbContext<MongoOutboxDbContext>((services, db) => db.UseMongoDB(services.GetRequiredService<IMongoClient>(), options.DatabaseName));

        return builder.UseStore<EntityFrameworkOutboxStore<TContext>>();
    }
}
