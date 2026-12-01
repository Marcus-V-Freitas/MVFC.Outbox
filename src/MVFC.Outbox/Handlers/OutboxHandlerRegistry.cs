using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Messages;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace MVFC.Outbox.Handlers;

internal sealed class OutboxHandlerRegistry(
    IServiceScopeFactory scopes,
    IReadOnlyDictionary<string, Func<IServiceProvider, OutboxMessage, CancellationToken, ValueTask>> handlers,
    ILogger logger)
{
    public async ValueTask<bool> TryExecuteAsync(OutboxMessage message, CancellationToken cancellationToken)
    {
        if (!handlers.TryGetValue(message.MessageType, out var execute))
        {
            return false;
        }

        var scope = scopes.CreateAsyncScope();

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
                OutboxLog.ScopeDisposalFailed(logger, message.Id, exception);
            }
        }
    }
}
