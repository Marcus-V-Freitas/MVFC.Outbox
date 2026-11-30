using DotNet.Testcontainers.Builders;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;
using MongoDB.Bson;
using MongoDB.Driver;
using Testcontainers.MongoDb;
using Testcontainers.MySql;
using Testcontainers.PostgreSql;
using Testcontainers.PubSub;
using Xunit;

namespace MVFC.Outbox.Tests.Integration;

public sealed class InfrastructureFixture : IAsyncLifetime
{
    private readonly string? _previousEmulatorHost = Environment.GetEnvironmentVariable("PUBSUB_EMULATOR_HOST");
    public MongoDbContainer Mongo { get; } = new MongoDbBuilder("mongo:8.0").WithUsername("outbox").WithPassword("outbox-test-password").WithReplicaSet("rs0").Build();
    public PostgreSqlContainer PostgreSql
    {
        get;
    } = new PostgreSqlBuilder("postgres:18.3").WithDatabase("outbox_tests")
        .WithWaitStrategy(Wait.ForUnixContainer()
            .UntilCommandIsCompleted("pg_isready", "--host", "localhost", "--dbname", "outbox_tests", "--username", "postgres")
            .UntilExternalTcpPortIsAvailable(5432)).Build();
    public MySqlContainer MySql
    {
        get;
    } = new MySqlBuilder("mysql:8.0")
        .WithWaitStrategy(Wait.ForUnixContainer()
            .UntilCommandIsCompleted("mysql", "test", "--wait", "--silent", "--execute=SELECT 1;")
            .UntilExternalTcpPortIsAvailable(3306)).Build();
    public PubSubContainer PubSub
    {
        get;
    } = new PubSubBuilder("gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators")
        .WithWaitStrategy(Wait.ForUnixContainer().UntilMessageIsLogged("(?s).*started.*$")
            .UntilExternalTcpPortIsAvailable(8085)).Build();

    /// <summary>Starts test containers and disables server wall-clock TTL sweeping so controlled application clock assertions stay deterministic.</summary>
    public async ValueTask InitializeAsync()
    {
        await Task.WhenAll(Mongo.StartAsync(TestContext.Current.CancellationToken), PostgreSql.StartAsync(TestContext.Current.CancellationToken),
            MySql.StartAsync(TestContext.Current.CancellationToken), PubSub.StartAsync(TestContext.Current.CancellationToken));
        var endpoint = new Uri(PubSub.GetEmulatorEndpoint()).Authority;
        Environment.SetEnvironmentVariable("PUBSUB_EMULATOR_HOST", endpoint);
        using var readiness = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        readiness.CancelAfter(TimeSpan.FromSeconds(30));
        var publisher = await new PublisherServiceApiClientBuilder
        {
            EmulatorDetection = EmulatorDetection.EmulatorOnly
        }.BuildAsync(readiness.Token);
        try
        {
            await publisher.CreateTopicAsync(new Topic { TopicName = new TopicName("outbox-tests", "readiness") }, readiness.Token);
        }
        catch
        {
            var logs = await PubSub.GetLogsAsync(ct: TestContext.Current.CancellationToken);
            Console.WriteLine($"Pub/Sub endpoint: {endpoint}\n{logs.Stdout}\n{logs.Stderr}");
            throw;
        }

        using var mongo = new MongoClient(Mongo.GetConnectionString());
        await mongo.GetDatabase("admin").RunCommandAsync<BsonDocument>(
            new BsonDocument { ["setParameter"] = 1, ["ttlMonitorEnabled"] = false },
            cancellationToken: TestContext.Current.CancellationToken);
    }

    public async ValueTask DisposeAsync()
    {
        Environment.SetEnvironmentVariable("PUBSUB_EMULATOR_HOST", _previousEmulatorHost);
        await PubSub.DisposeAsync();
        await MySql.DisposeAsync();
        await PostgreSql.DisposeAsync();
        await Mongo.DisposeAsync();
    }
}
