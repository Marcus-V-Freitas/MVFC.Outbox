using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.Mappings;
using MVFC.Outbox.Messages;

namespace MVFC.Outbox.Handlers;

internal static class OutboxHandlerInvoker
{
    public static ValueTask InvokeAsync<TMessage, THandler>(
        IServiceProvider services,
        OutboxMessage envelope,
        CancellationToken cancellationToken)
        where THandler : class, IOutboxHandler<TMessage>
    {
        var context = OutboxHandlerContextMapper.Map<TMessage>(envelope);

        return services.GetRequiredService<THandler>().HandleAsync(context, cancellationToken);
    }
}
