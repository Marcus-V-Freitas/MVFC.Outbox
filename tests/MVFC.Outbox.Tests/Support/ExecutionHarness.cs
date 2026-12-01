using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Transport;
using NSubstitute;
using Xunit;

namespace MVFC.Outbox.Tests.Support;

public sealed class ExecutionHarness : IAsyncDisposable
{
    public ServiceProvider Provider { get; }

    public ManualTimeProvider Clock { get; } = new ManualTimeProvider();

    public ExecutionProbe Probe { get; } = new ExecutionProbe();

    public IOutboxTransport Transport { get; } = Substitute.For<IOutboxTransport>();

    public OutboxOptions Options => Provider.GetRequiredService<OutboxOptions>();

    public static CancellationToken Token => TestContext.Current.CancellationToken;

    public ExecutionHarness(Action<IServiceCollection>? configure = null)
    {
        var services = new ServiceCollection();

        var database = Guid.NewGuid().ToString();

        services.AddDbContext<OutboxDbContext>(options => options.UseInMemoryDatabase(database));
        services.AddScoped<EntityFrameworkOutboxPersistence<OutboxDbContext>>();
        services.AddSingleton(Probe);
        services.AddSingleton<TimeProvider>(Clock);
        services.AddSingleton(Transport);
        services.AddOutbox(new ConfigurationBuilder().Build(), builder =>
        {
            builder.Options.Topics = TestData.Options().Topics;
            builder.Options.MaxDegreeOfParallelism = 2;
            builder.Options.LeaseDuration = TimeSpan.FromSeconds(30);
            builder.Options.LeaseRenewalInterval = TimeSpan.FromSeconds(5);
            builder.Options.ConfirmationTimeout = TimeSpan.FromSeconds(1);
            builder.Options.PublishTimeout = TimeSpan.FromMinutes(2);
            builder.Options.InitialRetryDelay = TimeSpan.FromSeconds(2);
            builder.UsePersistence<EntityFrameworkOutboxPersistence<OutboxDbContext>>();
        });
        services.AddScoped<IOutboxPersistence>(provider => new FaultingExecutionPersistence(
            provider.GetRequiredService<EntityFrameworkOutboxPersistence<OutboxDbContext>>(), Probe));
        configure?.Invoke(services);
        Provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
    }

    public async Task StageAsync(params OutboxMessage[] messages)
    {
        await using var scope = Provider.CreateAsyncScope();

        await scope.ServiceProvider.GetRequiredService<IOutboxPersistence>().StageAsync(messages, Token);
        await scope.ServiceProvider.GetRequiredService<OutboxDbContext>().SaveChangesAsync(Token);
    }

    public async Task<OutboxMessage> ReadAsync(Guid id)
    {
        await using var scope = Provider.CreateAsyncScope();

        return (await ((IOutboxExecutionPersistence)scope.ServiceProvider.GetRequiredService<IOutboxPersistence>()).ReadExecutionAsync(id, Token))!;
    }

    public async Task<ManualTimer> TimerAsync(Func<TimeSpan, bool> predicate)
    {
        ManualTimer timer;

        do
        {
            timer = await Clock.NextTimerAsync(Token);
        }
        while (!predicate(timer.DueTime));

        return timer;
    }

    public ValueTask DisposeAsync() => Provider.DisposeAsync();
}
