using MVFC.Outbox.Configuration;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Handlers;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Transport;
using Microsoft.Extensions.Logging;

namespace MVFC.Outbox.Processing;

public sealed class OutboxDispatcher
{
    private readonly IOutboxStore store;
    private readonly IOutboxTransport? transport;
    private readonly OutboxOptions options;
    private readonly TimeProvider clock;
    private readonly RetryDelay retryDelay;
    private readonly ILogger<OutboxDispatcher> logger;
    private readonly OutboxHandlerRegistry? handlers;

    public OutboxDispatcher(
        IOutboxStore store, IOutboxTransport transport, OutboxOptions options,
        TimeProvider clock, RetryDelay retryDelay, ILogger<OutboxDispatcher> logger)
        : this(store, transport, options, clock, retryDelay, logger, handlers: null)
    {
    }

    internal OutboxDispatcher(
        IOutboxStore store, IOutboxTransport? transport, OutboxOptions options,
        TimeProvider clock, RetryDelay retryDelay, ILogger<OutboxDispatcher> logger,
        OutboxHandlerRegistry? handlers)
    {
        this.store = store;
        this.transport = transport;
        this.options = options;
        this.clock = clock;
        this.retryDelay = retryDelay;
        this.logger = logger;
        this.handlers = handlers;
    }

    public async ValueTask<OutboxDispatchResult> DispatchAsync(bool retriesFirst = false, CancellationToken cancellationToken = default)
    {
        var messages = await store.ClaimAsync(clock.GetUtcNow().UtcDateTime, options.LeaseDuration, options.BatchSize, retriesFirst, cancellationToken).ConfigureAwait(false);
        var published = 0;
        var failed = 0;
        var lost = 0;

        var outcomes = await Task.WhenAll(messages.Select(message => PublishOneAsync(message, cancellationToken))).ConfigureAwait(false);

        foreach (var (message, errorCode, terminal) in outcomes)
        {
            var now = clock.GetUtcNow().UtcDateTime;
            if (errorCode is null)
            {
                if (await store.CompleteAsync(message.Id, message.LeaseToken!.Value, now,
                    now + options.ProcessedRetention, cancellationToken).ConfigureAwait(false))
                {
                    published++;
                }
                else
                {
                    lost++;
                }
            }
            else
            {
                var attempt = message.Attempts + 1;
                if (await store.FailAsync(message.Id, message.LeaseToken!.Value, now,
                    now + retryDelay.ForAttempt(attempt), errorCode, terminal || attempt >= options.MaximumAttempts,
                    cancellationToken).ConfigureAwait(false))
                {
                    failed++;
                }
                else
                {
                    lost++;
                }
            }
        }
        return new(messages.Count, published, failed, lost);
    }

    private async Task<(OutboxMessage Message, string? ErrorCode, bool Terminal)> PublishOneAsync(OutboxMessage message, CancellationToken cancellationToken)
    {
        if (message.LeaseToken is null)
            throw new InvalidOperationException("The store returned an unreserved message.");

        string? errorCode = null;
        var terminal = false;

        try
        {
            if (message.DestinationKind == OutboxDestinationKind.Handler)
            {
                using CancellationTokenSource timeout = new(options.HandlerTimeout, clock);
                using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeout.Token);

                if (!options.HandlerRoutes.TryGetValue(message.TopicId, out var alias) ||
                    !string.Equals(alias, message.MessageType, StringComparison.Ordinal))
                {
                    errorCode = "HandlerRouteMappingMissing";
                    terminal = true;
                }
                else if (handlers is null || !await handlers.TryExecuteAsync(message, linked.Token).ConfigureAwait(false))
                {
                    errorCode = "HandlerMappingMissing";
                    terminal = true;
                }
            }
            else if (message.DestinationKind != OutboxDestinationKind.Transport)
            {
                errorCode = "DestinationKindInvalid";
                terminal = true;
            }
            else if (transport is null)
            {
                errorCode = "TransportNotConfigured";
                terminal = true;
            }
            else if (!options.Topics.TryGetValue(message.TopicId, out var topic))
            {
                errorCode = "TopicMappingMissing";
                terminal = true;
            }
            else
            {
                using CancellationTokenSource timeout = new(options.PublishTimeout, clock);
                using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeout.Token);
                await transport.PublishAsync(message, topic, linked.Token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            errorCode = exception.GetType().Name;
            OutboxLog.PublicationFailed(logger, message.Id, message.TopicId, exception);
        }

        return (message, errorCode, terminal);
    }
}
