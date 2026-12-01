using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Persistence;

namespace MVFC.Outbox.MySql.Extensions;

public static class MySqlOutboxExtensions
{
    /// <summary>Registers only persistence services for schema initialization; no worker is started.</summary>
    public static IServiceCollection AddMySqlOutboxSchema(this IServiceCollection services, string connectionString)
    {
        ArgumentNullException.ThrowIfNull(services);

        var builder = new OutboxBuilder(services, new OutboxOptions(), new Aggregates.AggregateRegistry());

        builder.UseMySql(connectionString);

        return services;
    }

    public static OutboxBuilder UseMySql(this OutboxBuilder builder, string connectionString)
    {
        builder.UseMySql<OutboxDbContext>(connectionString);

        return builder;
    }

    public static OutboxBuilder UseMySql<TContext>(this OutboxBuilder builder, string connectionString) where TContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);

        builder.Services.AddDbContext<OutboxDbContext>(options => options.UseMySQL(connectionString));
        builder.Services.AddSingleton(new RelationalOutboxSchemaQueries(
            "SELECT CAST(COUNT(*) AS SIGNED) AS Value FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 'outbox'",
            "SELECT CAST(COUNT(*) AS SIGNED) AS Value FROM information_schema.statistics WHERE table_schema = DATABASE() AND table_name = 'outbox' AND index_name = '{0}'"));
        builder.Services.AddScoped<IOutboxSchemaInitializer, RelationalOutboxSchemaInitializer>();

        return builder.UsePersistence<EntityFrameworkOutboxPersistence<TContext>>();
    }
}
