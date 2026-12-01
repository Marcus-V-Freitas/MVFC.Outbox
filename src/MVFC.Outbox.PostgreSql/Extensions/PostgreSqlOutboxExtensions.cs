using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Persistence;

namespace MVFC.Outbox.PostgreSql.Extensions;

public static class PostgreSqlOutboxExtensions
{
    /// <summary>Registers only persistence services for schema initialization; no worker is started.</summary>
    public static IServiceCollection AddPostgreSqlOutboxSchema(this IServiceCollection services, string connectionString)
    {
        ArgumentNullException.ThrowIfNull(services);

        var builder = new OutboxBuilder(services, new OutboxOptions(), new Aggregates.AggregateRegistry());

        builder.UsePostgreSql(connectionString);

        return services;
    }

    public static OutboxBuilder UsePostgreSql(this OutboxBuilder builder, string connectionString)
    {
        builder.UsePostgreSql<OutboxDbContext>(connectionString);

        return builder;
    }

    public static OutboxBuilder UsePostgreSql<TContext>(this OutboxBuilder builder, string connectionString) where TContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);

        builder.Services.AddDbContext<OutboxDbContext>(options => options.UseNpgsql(connectionString));
        builder.Services.AddSingleton(new RelationalOutboxSchemaQueries(
            "SELECT COUNT(*)::integer AS \"Value\" FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = 'outbox'",
            "SELECT COUNT(*)::integer AS \"Value\" FROM pg_indexes WHERE schemaname = current_schema() AND tablename = 'outbox' AND indexname = '{0}'"));
        builder.Services.AddScoped<IOutboxSchemaInitializer, RelationalOutboxSchemaInitializer>();

        return builder.UsePersistence<EntityFrameworkOutboxPersistence<TContext>>();
    }
}
