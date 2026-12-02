using DotNet.Testcontainers.Containers;
using Testcontainers.MongoDb;
using Testcontainers.MySql;
using Testcontainers.PostgreSql;

namespace MVFC.Outbox.LoadBenchmarks;

internal sealed class LoadInfrastructure : IAsyncDisposable
{
    private readonly DockerContainer _container;

    internal LoadInfrastructure()
    {
        _container = LoadDatabase.Provider switch
        {
            "mongo" or "mongoef" => new MongoDbBuilder("mongo:8.0").WithUsername("outbox").WithPassword("load-local-password").WithReplicaSet("rs0").Build(),
            "mysql" => new MySqlBuilder("mysql:8.0").WithDatabase("outbox_load").Build(),
            "postgres" => new PostgreSqlBuilder("postgres:18.3").WithDatabase("outbox_load").Build(),
            _ => throw new InvalidOperationException("Choose postgres, mysql, mongo or mongoef in OUTBOX_LOAD_PROVIDER.")
        };
    }

    internal async Task StartAsync(CancellationToken cancellationToken)
    {
        await _container.StartAsync(cancellationToken).ConfigureAwait(false);

        var connection = _container switch
        {
            MongoDbContainer mongo => mongo.GetConnectionString(),
            MySqlContainer mysql => mysql.GetConnectionString(),
            PostgreSqlContainer postgres => postgres.GetConnectionString(),
            _ => throw new InvalidOperationException("Unsupported load container.")
        };

        Environment.SetEnvironmentVariable("OUTBOX_LOAD_CONNECTION", connection);
    }

    public ValueTask DisposeAsync() => _container.DisposeAsync();
}
