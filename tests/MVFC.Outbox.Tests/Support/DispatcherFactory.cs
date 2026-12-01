using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Transport;

namespace MVFC.Outbox.Tests.Support;

public sealed class DispatcherFactory : IDisposable
{
    private readonly List<ServiceProvider> _providers = [];

    public OutboxDispatcher Create(
        IOutboxExecutionPersistence persistence, IOutboxTransport transport, OutboxOptions options,
        TimeProvider clock, ILogger<OutboxDispatcher>? logger = null)
    {
        var services = new ServiceCollection();

        services.AddSingleton<IOutboxPersistence>(persistence);
        services.AddSingleton(transport);

        var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });

        _providers.Add(provider);

        return new OutboxDispatcher(persistence, provider.GetRequiredService<IServiceScopeFactory>(), options, clock,
            new RetryDelay(options, new Random(123)), logger ?? NullLogger<OutboxDispatcher>.Instance);
    }

    public void Dispose()
    {
        foreach (var provider in _providers)
            provider.Dispose();
    }
}
