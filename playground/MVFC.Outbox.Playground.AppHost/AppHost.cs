using MVFC.Aspire.Helpers.GcpPubSub;
using MVFC.Aspire.Helpers.GcpPubSub.Models;
using MVFC.Aspire.Helpers.Mongo;

namespace MVFC.Outbox.Playground.AppHost;

public partial class Program
{
    public static async Task Main(string[] args)
    {
        var builder = DistributedApplication.CreateBuilder(args);

        var subscriber = builder.AddDotnetProject("pubsub-subscriber", "../MVFC.Outbox.Playground.Subscriber/MVFC.Outbox.Playground.Subscriber.csproj", options => options.ExcludeLaunchProfile = true)
                                .WithHttpEndpoint(port: 5270, targetPort: 5270, name: "http", isProxied: false)
                                .WithEndpoint("http", endpoint => endpoint.TargetHost = "0.0.0.0")
                                .WithHttpHealthCheck("/health/ready");

        var mongo = builder.AddMongoReplicaSet("mongo")
                           .WithPrimaryHealthCheck()
                           .WithDataVolume("outbox-mongo-data");

        var postgresPassword = builder.AddParameter("postgres-password", secret: true);

        var postgres = builder.AddPostgres("postgres", password: postgresPassword)
                              .WithImageTag("18.3")
                              .WithDataVolume("outbox-postgres-playground-data")
                              .AddDatabase("application", "outbox_postgres_playground");

        var pubsub = builder.AddGcpPubSub("pubsub")
                            .WithWaitTimeout(30)
                            .WithPubSubConfigs(new PubSubConfig("outbox-playground", messageConfigs:
                            [
                                new MessageConfig("orders-created", "orders-created-observer", "/messages")
                                {
                                    PushEndpointReference = subscriber.GetEndpoint("http"),
                                },
                                new MessageConfig("orders-audited", "orders-audited-observer", "/messages")
                                {
                                    PushEndpointReference = subscriber.GetEndpoint("http"),
                                },
                                new MessageConfig("customers-registered", "customers-registered-observer", "/messages")
                                {
                                    PushEndpointReference = subscriber.GetEndpoint("http"),
                                }
                            ]));

        builder.AddGcpPubSubUI("pubsub-ui").WithReference(pubsub);

        var mongoApi = builder.AddDotnetProject("mongo-api", "../MVFC.Outbox.Playground.MongoDB/MVFC.Outbox.Playground.MongoDB.csproj", options => options.LaunchProfileName = "https")
                              .WithEnvironment("ConnectionStrings__Application", mongo.Resource.ConnectionStringExpression)
                              .WithEnvironment("Outbox__Mode", "ProducerOnly")
                              .WithEnvironment("Outbox__Advanced__BacklogSamplingInterval", "00:00:10")
                              .WithReference(pubsub).WaitFor(pubsub).WaitFor(mongo)
                              .WithHttpHealthCheck("/health/ready", endpointName: "http");

        builder.AddDotnetProject("mongo-worker", "../MVFC.Outbox.Playground.MongoDB/MVFC.Outbox.Playground.MongoDB.csproj", options => options.ExcludeLaunchProfile = true)
               .WithHttpEndpoint(name: "http")
               .WithEnvironment("ConnectionStrings__Application", mongo.Resource.ConnectionStringExpression)
               .WithEnvironment("Outbox__Mode", "ConsumerProducer")
               .WithReference(pubsub).WaitFor(pubsub).WaitFor(mongoApi)
               .WithHttpHealthCheck("/health/ready");

        var mongoEfApi = builder.AddDotnetProject("mongoef-api", "../MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore/MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore.csproj", options => options.LaunchProfileName = "https")
                                .WithEnvironment("ConnectionStrings__Application", mongo.Resource.ConnectionStringExpression)
                                .WithEnvironment("Outbox__Mode", "ProducerOnly")
                              .WithEnvironment("Outbox__Advanced__BacklogSamplingInterval", "00:00:10")
                                .WithReference(pubsub).WaitFor(pubsub).WaitFor(mongo)
                                .WithHttpHealthCheck("/health/ready", endpointName: "http");

        builder.AddDotnetProject("mongoef-worker", "../MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore/MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore.csproj", options => options.ExcludeLaunchProfile = true)
               .WithHttpEndpoint(name: "http")
               .WithEnvironment("ConnectionStrings__Application", mongo.Resource.ConnectionStringExpression)
               .WithEnvironment("Outbox__Mode", "ConsumerProducer")
               .WithReference(pubsub).WaitFor(pubsub).WaitFor(mongoEfApi)
               .WithHttpHealthCheck("/health/ready");

        var postgresApi = builder.AddDotnetProject("postgres-api", "../MVFC.Outbox.Playground.PostgreSql/MVFC.Outbox.Playground.PostgreSql.csproj", options => options.LaunchProfileName = "https")
                                 .WithReference(postgres)
                                 .WithEnvironment("Outbox__Mode", "ProducerOnly")
                                 .WithEnvironment("Outbox__Advanced__BacklogSamplingInterval", "00:00:10")
                                 .WithReference(pubsub).WaitFor(pubsub).WaitFor(postgres)
                                 .WithHttpHealthCheck("/health/ready", endpointName: "http");

        builder.AddDotnetProject("postgres-worker", "../MVFC.Outbox.Playground.PostgreSql/MVFC.Outbox.Playground.PostgreSql.csproj", options => options.ExcludeLaunchProfile = true)
               .WithHttpEndpoint(name: "http")
               .WithReference(postgres)
               .WithEnvironment("Outbox__Mode", "ConsumerProducer")
               .WithReference(pubsub).WaitFor(pubsub).WaitFor(postgresApi)
               .WithHttpHealthCheck("/health/ready");

        builder.AddDotnetProject("postgres-worker-2", "../MVFC.Outbox.Playground.PostgreSql/MVFC.Outbox.Playground.PostgreSql.csproj", options => options.ExcludeLaunchProfile = true)
               .WithHttpEndpoint(name: "http")
               .WithReference(postgres)
               .WithEnvironment("Outbox__Mode", "ConsumerProducer")
               .WithReference(pubsub).WaitFor(pubsub).WaitFor(postgresApi)
               .WithHttpHealthCheck("/health/ready");

        await builder.Build().RunAsync().ConfigureAwait(false);
    }
}
