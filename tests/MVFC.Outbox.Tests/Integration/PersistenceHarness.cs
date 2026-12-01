using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using MongoDB.Driver;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Messages;
using MVFC.Outbox.MongoDB.EntityFrameworkCore.Extensions;
using MVFC.Outbox.MongoDB.Extensions;
using MVFC.Outbox.MySql.Extensions;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.PostgreSql.Extensions;
using MVFC.Outbox.Tests.Support;
using Xunit;

namespace MVFC.Outbox.Tests.Integration;

public sealed class PersistenceHarness : IAsyncDisposable
{
    private readonly ServiceProvider _provider;

    private readonly AsyncServiceScope _scope;

    public IServiceProvider Services => _scope.ServiceProvider;

    public IOutboxPersistence Persistence => Services.GetRequiredService<IOutboxPersistence>();

    public TestApplicationDbContext Context => Services.GetRequiredService<TestApplicationDbContext>();

    public IMongoDatabase MongoDatabase => Services.GetRequiredService<IMongoClient>().GetDatabase("outbox_contracts");

    public ProviderKind Kind { get; }

    private PersistenceHarness(ServiceProvider provider, ProviderKind kind)
    {
        _provider = provider;
        _scope = provider.CreateAsyncScope();
        Kind = kind;
    }

    public static Task<PersistenceHarness> CreateAsync(InfrastructureFixture fixture, ProviderKind kind,
        params IInterceptor[] interceptors) => CreateConfiguredAsync(fixture, kind, _ =>
        {
        }, interceptors);

    public static async Task<PersistenceHarness> CreateConfiguredAsync(InfrastructureFixture fixture, ProviderKind kind,
        Action<IServiceCollection> configure,
        params IInterceptor[] interceptors)
    {
        var services = new ServiceCollection();

        services.AddLogging();
        services.AddSingleton<BusinessHandlerProbe>();
        services.AddSingleton<TimeProvider>(new FixedTimeProvider());

        if (kind != ProviderKind.MongoDriver)
            services.AddDbContext<TestApplicationDbContext>(options =>
            {
                options.AddInterceptors(interceptors);

                if (kind == ProviderKind.PostgreSql)
                    options.UseNpgsql(fixture.PostgreSql.GetConnectionString());
                else if (kind == ProviderKind.MySql)
                    options.UseMySQL(fixture.MySql.GetConnectionString());
                else
                    options.UseMongoDB(fixture.Mongo.GetConnectionString(), "outbox_contracts");
            });

        services.AddOutbox(new ConfigurationBuilder().Build(), builder =>
        {
            builder.Options.Topics = TestData.Options().Topics;
            builder.MapAggregate<BusinessRecord, string>(x => x.Id, "order");
            builder.Options.HandlerRoutes.Add(Guid.Parse("a6d21ecc-9cd9-4486-8174-e7f3cae7acb8"), "order");
            builder.Handle<BusinessRecord, BusinessRecordHandler>();

            if (kind == ProviderKind.PostgreSql)
                builder.UsePostgreSql<TestApplicationDbContext>(fixture.PostgreSql.GetConnectionString());
            else if (kind == ProviderKind.MySql)
                builder.UseMySql<TestApplicationDbContext>(fixture.MySql.GetConnectionString());
            else if (kind == ProviderKind.MongoEntityFramework)
                builder.UseMongoDBEntityFramework<TestApplicationDbContext>(options =>
                {
                    options.ConnectionString = fixture.Mongo.GetConnectionString();
                    options.DatabaseName = "outbox_contracts";
                });
            else
                builder.UseMongoDB(options =>
                {
                    options.ConnectionString = fixture.Mongo.GetConnectionString();
                    options.DatabaseName = "outbox_contracts";
                });
        });
        configure(services);

        var harness = new PersistenceHarness(services.BuildServiceProvider(), kind);

        if (kind is ProviderKind.PostgreSql or ProviderKind.MySql)
        {
            await harness.Context.Database.EnsureDeletedAsync(TestContext.Current.CancellationToken);
            await harness.Context.Database.EnsureCreatedAsync(TestContext.Current.CancellationToken);
        }
        else
            await harness.Services.GetRequiredService<IMongoClient>().DropDatabaseAsync("outbox_contracts", TestContext.Current.CancellationToken);

        await harness.Services.GetRequiredService<IOutboxSchemaInitializer>().InitializeAsync(TestContext.Current.CancellationToken);

        return harness;
    }

    public async Task StageAndCommitAsync(params OutboxMessage[] messages)
    {
        await Persistence.StageAsync(messages, TestContext.Current.CancellationToken);

        if (Kind != ProviderKind.MongoDriver)
            await Context.SaveChangesAsync(TestContext.Current.CancellationToken);
    }

    public async Task<IReadOnlyList<OutboxMessage>> ReadAsync()
    {
        if (Kind == ProviderKind.MongoDriver)
            return await MongoDatabase.GetCollection<OutboxMessage>("outbox").Find(FilterDefinition<OutboxMessage>.Empty)
                .ToListAsync(TestContext.Current.CancellationToken);

        return await Context.Set<OutboxMessage>().AsNoTracking().ToListAsync(TestContext.Current.CancellationToken);
    }

    public AsyncServiceScope NewScope() => _provider.CreateAsyncScope();

    public async ValueTask DisposeAsync()
    {
        await _scope.DisposeAsync();
        await _provider.DisposeAsync();
    }
}
