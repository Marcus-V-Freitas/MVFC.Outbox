using System.Diagnostics;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Handlers;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Transport;

namespace MVFC.Outbox.Processing;

public sealed class OutboxDispatcher
{
    private readonly IOutboxStore store;
    private readonly OutboxOptions options;
    private readonly TimeProvider clock;
    private readonly RetryDelay retryDelay;
    private readonly ILogger<OutboxDispatcher> logger;
    private readonly OutboxMessageProcessor processor;

    public OutboxDispatcher(
        IOutboxStore store, IOutboxTransport transport, OutboxOptions options,
        TimeProvider clock, RetryDelay retryDelay, ILogger<OutboxDispatcher> logger)
        : this(store, transport, options, clock, retryDelay, logger, handlers: null)
    {
    }

    internal OutboxDispatcher(
        IOutboxStore store, IOutboxTransport? transport, OutboxOptions options,
        TimeProvider clock, RetryDelay retryDelay, ILogger<OutboxDispatcher> logger,
        OutboxHandlerRegistry? handlers, IServiceScopeFactory? scopes = null)
    {
        this.store = store;
        this.options = options;
        this.clock = clock;
        this.retryDelay = retryDelay;
        this.logger = logger;
        processor = new(options, clock, logger, transport, handlers, scopes, store.GetType().Name);
    }

    public async ValueTask<OutboxDispatchResult> DispatchAsync(bool retriesFirst = false, CancellationToken cancellationToken = default)
    {
        using var activity = OutboxTelemetry.ActivitySource.StartActivity("outbox.dispatch");
        var total = new OutboxDispatchResult(0, 0, 0, 0);
        var parallelism = options.MaxDegreeOfParallelism ?? options.BatchSize;

        while (total.Claimed < options.BatchSize)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var count = Math.Min(parallelism, options.BatchSize - total.Claimed);
            var messages = await ClaimAsync(count, retriesFirst, cancellationToken).ConfigureAwait(false);

            if (messages.Count == 0)
                break;

            var window = await ProcessWindowAsync(messages, cancellationToken).ConfigureAwait(false);
            total = new(total.Claimed + window.Claimed, total.Published + window.Published, total.Failed + window.Failed, total.LostLeases + window.LostLeases);

            if (messages.Count < count)
                break;
        }

        return total;
    }

    private async ValueTask<IReadOnlyList<OutboxMessage>> ClaimAsync(int count, bool retriesFirst, CancellationToken token)
    {
        var started = Stopwatch.GetTimestamp();

        try
        {
            return await store.ClaimAsync(clock.GetUtcNow().UtcDateTime, options.LeaseDuration, count, retriesFirst, token).ConfigureAwait(false);
        }
        finally
        {
            RecordStoreDuration(started, "claim");
        }
    }

    private async ValueTask<OutboxDispatchResult> ProcessWindowAsync(IReadOnlyList<OutboxMessage> messages, CancellationToken token)
    {
        var published = 0;
        var failed = 0;
        var lost = 0;
        Exception? confirmationFailure = null;
        var operations = messages.Select(message => processor.ProcessAsync(message, token)).ToArray();

        try
        {
            await foreach (var operation in Task.WhenEach(operations).ConfigureAwait(false))
            {
                var result = await operation.ConfigureAwait(false);
                token.ThrowIfCancellationRequested();
                try
                {
                    if (!await ConfirmAsync(result, token).ConfigureAwait(false))
                    {
                        lost++;
                    }
                    else if (result.ErrorCode is null)
                    {
                        published++;
                    }
                    else
                    {
                        failed++;
                    }
                }
                catch (Exception exception) when (!token.IsCancellationRequested)
                {
                    confirmationFailure ??= exception;
                    OutboxLog.ConfirmationFailed(logger, result.Message.Id, exception);
                }
            }
        }
        finally
        {
            await Task.WhenAll(operations).ConfigureAwait(false);
        }

        if (confirmationFailure is not null)
            ExceptionDispatchInfo.Capture(confirmationFailure).Throw();

        return new(messages.Count, published, failed, lost);
    }

    private async ValueTask<bool> ConfirmAsync(OutboxProcessingResult result, CancellationToken token)
    {
        using var activity = OutboxTelemetry.ActivitySource.StartActivity("outbox.confirm");
        using CancellationTokenSource timeout = new(options.ConfirmationTimeout, clock);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(token, timeout.Token);

        var started = Stopwatch.GetTimestamp();
        var now = clock.GetUtcNow().UtcDateTime;
        var message = result.Message;
        var attempt = message.Attempts + 1;
        var terminal = result.Terminal || attempt >= options.MaximumAttempts;

        try
        {
            var saved = result.ErrorCode is null
                ? await store.CompleteAsync(message.Id, message.LeaseToken!.Value, now, now + options.ProcessedRetention, linked.Token).ConfigureAwait(false)
                : await store.FailAsync(message.Id, message.LeaseToken!.Value, now,
                    now + retryDelay.ForAttempt(attempt), result.ErrorCode, terminal, linked.Token).ConfigureAwait(false);

            OutboxTelemetry.RecordConfirmation(saved, result.ErrorCode is null, terminal, store.GetType().Name, message.DestinationKind.ToString());

            return saved;
        }
        finally
        {
            RecordStoreDuration(started, result.ErrorCode is null ? "complete" : "fail");
        }
    }

    private void RecordStoreDuration(long started, string operation) =>
        OutboxTelemetry.StoreDuration.Record(Stopwatch.GetElapsedTime(started).TotalSeconds,
            new KeyValuePair<string, object?>("provider", store.GetType().Name), new("operation", operation));
}
