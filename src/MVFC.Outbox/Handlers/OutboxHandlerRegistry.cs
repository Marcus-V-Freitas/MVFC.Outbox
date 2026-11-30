using MVFC.Outbox.Messages;
using Microsoft.Extensions.DependencyInjection;

namespace MVFC.Outbox.Handlers;

internal sealed class OutboxHandlerRegistry(
    IServiceScopeFactory scopes,
    IReadOnlyDictionary<string, Func<IServiceProvider, OutboxMessage, CancellationToken, ValueTask>> handlers)
{
    public async ValueTask<bool> TryExecuteAsync(OutboxMessage message, CancellationToken cancellationToken)
    {
        if (!handlers.TryGetValue(message.MessageType, out var execute))
        {
            return false;
        }

        var scope = scopes.CreateAsyncScope();
        await using var disposal = scope.ConfigureAwait(false);

        await execute(scope.ServiceProvider, message, cancellationToken).ConfigureAwait(false);
        return true;
    }
}
