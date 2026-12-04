using System.Data;
using System.Globalization;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Bson.Serialization;
using MongoDB.Driver;
using MongoDB.Driver.Core.Events;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Messages;
using MVFC.Outbox.MongoDB;
using MVFC.Outbox.MongoDB.EntityFrameworkCore;
using MVFC.Outbox.MongoDB.EntityFrameworkCore.Extensions;
using MVFC.Outbox.MongoDB.Extensions;
using MVFC.Outbox.MySql.Extensions;
using MVFC.Outbox.PostgreSql.Extensions;

namespace MVFC.Outbox.LoadBenchmarks;

internal sealed class LoadDatabase(IServiceProvider services)
{
    private readonly IServiceProvider _services = services;

    internal async Task ExplainClaimAsync(string directory, Trial trial, CancellationToken cancellationToken)
    {
        if (!IsMongo || Environment.GetEnvironmentVariable("OUTBOX_LOAD_EXPLAIN") != "true")
        {
            return;
        }

        var now = DateTimeOffset.UtcNow.UtcDateTime;

        var filter = Builders<OutboxMessage>.Filter.Where(x => x.Status != OutboxStatus.Processed && !x.IsTerminal &&
            x.NextAttemptAtUtc <= now && (x.LeaseUntilUtc == null || x.LeaseUntilUtc <= now));

        var args = new RenderArgs<OutboxMessage>(Collection.DocumentSerializer, BsonSerializer.SerializerRegistry);

        foreach (var retriesFirst in new[] { false, true })
        {
            var sorts = Builders<OutboxMessage>.Sort;

            var sort = retriesFirst ? sorts.Descending(x => x.Status) : sorts.Ascending(x => x.Status);

            sort = sort.Descending(x => x.Priority).Ascending(x => x.QueuedAtUtc).Ascending(x => x.Id);

            var plan = await Collection.Database.RunCommandAsync<BsonDocument>(new BsonDocument
            {
                ["explain"] = new BsonDocument
                {
                    ["find"] = Collection.CollectionNamespace.CollectionName,
                    ["filter"] = filter.Render(args),
                    ["sort"] = sort.Render(args),
                    ["limit"] = 1,
                },
                ["verbosity"] = "executionStats",
            }, cancellationToken: cancellationToken).ConfigureAwait(false);

            var name = $"query-plan-{trial.Replicas}-{trial.Number}-{(retriesFirst ? "retry" : "ready")}.json";

            await File.WriteAllTextAsync(Path.Combine(directory, name), plan.ToJson(new JsonWriterSettings
            {
                Indent = true,
                OutputMode = JsonOutputMode.CanonicalExtendedJson,
            }), cancellationToken).ConfigureAwait(false);
        }
    }

    internal static string Provider => Environment.GetEnvironmentVariable("OUTBOX_LOAD_PROVIDER") ?? "postgres";

    internal static bool IsMongo => Provider is "mongo" or "mongoef";

    private DbContext Context => Provider == "mongoef"
        ? _services.GetRequiredService<MongoOutboxDbContext>()
        : _services.GetRequiredService<OutboxDbContext>();

    private IMongoCollection<OutboxMessage> Collection => _services.GetRequiredService<IMongoClient>()
        .GetDatabase("outbox_load").GetCollection<OutboxMessage>("outbox");

    internal static void Configure(OutboxBuilder outbox, StageMeasurements? stages)
    {
        var connection = Environment.GetEnvironmentVariable("OUTBOX_LOAD_CONNECTION")!;

        if (IsMongo)
        {
            var settings = MongoClientSettings.FromConnectionString(connection);

            if (stages is not null)
            {
                settings.ClusterConfigurator = cluster =>
                {
                    cluster.Subscribe<CommandSucceededEvent>(command => stages.Record($"mongo.{command.CommandName}", command.Duration.TotalMilliseconds));
                    cluster.Subscribe<CommandFailedEvent>(command => stages.Record($"mongo.failed.{command.CommandName}", command.Duration.TotalMilliseconds));
                };
            }

            outbox.Services.AddSingleton<IMongoClient>(new MongoClient(settings));

            if (Provider == "mongo")
            {
                outbox.UseMongoDB(options => ConfigureMongo(options, connection));
            }
            else
            {
                outbox.UseMongoDBEntityFramework(options => ConfigureMongo(options, connection));
            }
        }
        else if (Provider == "mysql")
        {
            outbox.UseMySql(connection);
        }
        else
        {
            outbox.UsePostgreSql(connection);
        }
    }

    internal async Task ClearAsync(CancellationToken cancellationToken)
    {
        // This database belongs exclusively to the current disposable load container.
        if (IsMongo)
        {
            await Collection.DeleteManyAsync(FilterDefinition<OutboxMessage>.Empty, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            await Context.Set<OutboxMessage>().ExecuteDeleteAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    internal async Task CommitAsync(CancellationToken cancellationToken)
    {
        if (Provider != "mongo")
        {
            await Context.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
            Context.ChangeTracker.Clear();
        }
    }

    internal async Task<int> CountProcessedAsync(CancellationToken cancellationToken) => Provider == "mongo"
        ? checked((int)await Collection.CountDocumentsAsync(message => message.Status == OutboxStatus.Processed, cancellationToken: cancellationToken).ConfigureAwait(false))
        : await Context.Set<OutboxMessage>().CountAsync(message => message.Status == OutboxStatus.Processed, cancellationToken).ConfigureAwait(false);

    internal async Task<List<OutboxMessage>> ReadAsync(CancellationToken cancellationToken) => Provider == "mongo"
        ? await Collection.Find(FilterDefinition<OutboxMessage>.Empty).ToListAsync(cancellationToken).ConfigureAwait(false)
        : await Context.Set<OutboxMessage>().AsNoTracking().ToListAsync(cancellationToken).ConfigureAwait(false);

    internal Task<long?> LockWaitsAsync(CancellationToken cancellationToken) => ReadCounterAsync(
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'",
        "SHOW GLOBAL STATUS LIKE 'Innodb_row_lock_current_waits'", cancellationToken);

    internal Task<long?> DeadlocksAsync(CancellationToken cancellationToken) => ReadCounterAsync(
        "SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()",
        "SHOW GLOBAL STATUS LIKE 'Innodb_deadlocks'", cancellationToken);

    private async Task<long?> ReadCounterAsync(string postgresSql, string mysqlSql, CancellationToken cancellationToken)
    {
        if (IsMongo)
        {
            return null;
        }

        var connection = Context.Database.GetDbConnection();

        if (connection.State != ConnectionState.Open)
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        }

        await using var command = connection.CreateCommand();

        command.CommandText = Provider == "mysql" ? mysqlSql : postgresSql;

        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);

        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        var column = Provider == "mysql" ? 1 : 0;

        return Convert.ToInt64(reader.GetValue(column), CultureInfo.InvariantCulture);
    }

    private static void ConfigureMongo(MongoOutboxOptions options, string connection)
    {
        options.ConnectionString = connection;
        options.DatabaseName = "outbox_load";
    }
}
