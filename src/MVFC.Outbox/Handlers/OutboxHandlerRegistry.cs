using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Messages;

namespace MVFC.Outbox.Handlers;

internal sealed class OutboxHandlerRegistry(
    IServiceScopeFactory scopes,
    IReadOnlyDictionary<string, Func<IServiceProvider, OutboxMessage, CancellationToken, ValueTask>> handlers,
    ILogger logger)
{
    private readonly IServiceScopeFactory _scopes = scopes;

    private readonly IReadOnlyDictionary<string, Func<IServiceProvider, OutboxMessage, CancellationToken, ValueTask>> _handlers = handlers;

    private readonly ILogger _logger = logger;

    public async ValueTask<bool> TryExecuteAsync(OutboxMessage message, CancellationToken cancellationToken)
    {
        if (!_handlers.TryGetValue(message.MessageType, out var execute))
        {
            return false;
        }

        var scope = _scopes.CreateAsyncScope();

        try
        {
            await execute(scope.ServiceProvider, message, cancellationToken).ConfigureAwait(false);

            return true;
        }
        finally
        {
            try
            {
                await scope.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                _logger.ScopeDisposalFailed(message.Id, exception);
            }
        }
    }
}
