using System.Diagnostics;
using System.Runtime.ExceptionServices;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Handlers;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Processing.Dispatching;
using MVFC.Outbox.Processing.Execution;
using MVFC.Outbox.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace MVFC.Outbox.Processing;

public sealed class OutboxDispatcher
{
    private readonly IOutboxStore _store;
    private readonly OutboxOptions _options;
    private readonly TimeProvider _clock;
    private readonly RetryDelay _retryDelay;
    private readonly ILogger<OutboxDispatcher> _logger;
    private readonly OutboxMessageProcessor _processor;
    private readonly IServiceScopeFactory? _scopes;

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
        _store = store;
        _options = options;
        _clock = clock;
        _retryDelay = retryDelay;
        _logger = logger;
        _scopes = scopes;

        OutboxDelivery delivery = new(options, transport, handlers, scopes, logger);

        _processor = new(options, clock, logger, delivery, store.GetType().Name);
    }

    public async ValueTask<OutboxDispatchResult> DispatchAsync(bool retriesFirst = false, CancellationToken cancellationToken = default)
    {
        using var activity = OutboxTelemetry.ActivitySource.StartActivity("outbox.dispatch");

        if (_scopes is not null && _store is IOutboxExecutionStore)
            return await DispatchAvailableAsync(new(retriesFirst, _options.MaxDegreeOfParallelism ?? _options.BatchSize, _options.BatchSize), cancellationToken).ConfigureAwait(false);

        var total = new OutboxDispatchResult(0, 0, 0, 0);
        var parallelism = _options.MaxDegreeOfParallelism ?? _options.BatchSize;

        while (total.Claimed < _options.BatchSize)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var count = Math.Min(parallelism, _options.BatchSize - total.Claimed);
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

    internal ValueTask<OutboxDispatchResult> DispatchSingleAsync(bool retriesFirst, CancellationToken token) =>
        DispatchAvailableAsync(new(retriesFirst, 1, 1), token);

    private async ValueTask<OutboxDispatchResult> DispatchAvailableAsync(DispatchRequest request, CancellationToken token)
    {
        DispatchCycle cycle = new(request);
        OutboxExecution execution = new(_scopes!, _options, _clock, _retryDelay, _logger, _processor);

        while (cycle.Active.Count > 0 || (!cycle.Exhausted && cycle.Claimed < request.BatchSize && !token.IsCancellationRequested))
        {
            if (!cycle.Exhausted && !token.IsCancellationRequested && cycle.Claimed < request.BatchSize && cycle.Active.Count < request.Parallelism)
                await AdmitAsync(cycle, execution, token).ConfigureAwait(false);

            if (cycle.Active.Count == 0)
                break;

            var result = await TakeCompletedAsync(cycle).ConfigureAwait(false);

            cycle.Total = new(cycle.Total.Claimed + result.Claimed, cycle.Total.Published + result.Published,
                cycle.Total.Failed + result.Failed, cycle.Total.LostLeases + result.LostLeases);
        }

        if (cycle.ReservationFailure is not null)
            ExceptionDispatchInfo.Capture(cycle.ReservationFailure).Throw();

        token.ThrowIfCancellationRequested();

        return cycle.Total;
    }

    private async ValueTask AdmitAsync(DispatchCycle cycle, OutboxExecution execution, CancellationToken token)
    {
        var capacity = Math.Min(cycle.Request.Parallelism - cycle.Active.Count, cycle.Request.BatchSize - cycle.Claimed);

        try
        {
            var messages = await ClaimAvailableAsync(capacity, cycle.Request.RetriesFirst, token).ConfigureAwait(false);

            cycle.Claimed += messages.Count;
            cycle.Exhausted = messages.Count < capacity;

            foreach (var message in messages)
                cycle.Active.Add(execution.RunAsync(message, token));
        }
        catch (Exception exception)
        {
            cycle.ReservationFailure = exception;
            cycle.Exhausted = true;
        }
    }

    private static async Task<OutboxDispatchResult> TakeCompletedAsync(DispatchCycle cycle)
    {
        var finished = await Task.WhenAny(cycle.Active).ConfigureAwait(false);

        cycle.Active.Remove(finished);

        return await finished.ConfigureAwait(false);
    }

    private async ValueTask<IReadOnlyList<OutboxMessage>> ClaimAvailableAsync(int count, bool retriesFirst, CancellationToken token)
    {
        var started = Stopwatch.GetTimestamp();
        IReadOnlyList<OutboxMessage> messages;

        try
        {
            var claimScope = _scopes!.CreateAsyncScope();
            await using var disposal = claimScope.ConfigureAwait(false);
            var claimStore = claimScope.ServiceProvider.GetRequiredService<IOutboxStore>();

            messages = await claimStore.ClaimAsync(_clock.GetUtcNow().UtcDateTime - _options.ClockSkewTolerance,
                _options.LeaseDuration, count, retriesFirst, token).ConfigureAwait(false);
        }
        finally
        {
            RecordStoreDuration(started, "claim");
        }

        return messages;
    }

    private async ValueTask<IReadOnlyList<OutboxMessage>> ClaimAsync(int count, bool retriesFirst, CancellationToken token)
    {
        var started = Stopwatch.GetTimestamp();

        try
        {
            return await _store.ClaimAsync(_clock.GetUtcNow().UtcDateTime, _options.LeaseDuration, count, retriesFirst, token).ConfigureAwait(false);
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
        var operations = messages.Select(message => _processor.ProcessAsync(message, token)).ToArray();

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

                    OutboxLog.ConfirmationFailed(_logger, result.Message.Id, exception);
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
        using CancellationTokenSource timeout = new(_options.ConfirmationTimeout, _clock);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(token, timeout.Token);

        var started = Stopwatch.GetTimestamp();
        var now = _clock.GetUtcNow().UtcDateTime;
        var message = result.Message;
        var attempt = message.Attempts + 1;
        var terminal = result.Terminal || attempt >= _options.MaximumAttempts;

        try
        {
            var saved = result.ErrorCode is null
                ? await _store.CompleteAsync(message.Id, message.LeaseToken!.Value, now, now + _options.ProcessedRetention, linked.Token).ConfigureAwait(false)
                : await _store.FailAsync(message.Id, message.LeaseToken!.Value, now, now + _retryDelay.ForAttempt(attempt), result.ErrorCode, terminal, linked.Token).ConfigureAwait(false);

            OutboxTelemetry.RecordConfirmation(saved, result.ErrorCode is null, terminal, _store.GetType().Name, message.DestinationKind.ToString());

            return saved;
        }
        finally
        {
            RecordStoreDuration(started, result.ErrorCode is null ? "complete" : "fail");
        }
    }

    private void RecordStoreDuration(long started, string operation) =>
        OutboxTelemetry.StoreDuration.Record(Stopwatch.GetElapsedTime(started).TotalSeconds,
            new KeyValuePair<string, object?>("provider", _store.GetType().Name), new("operation", operation));
}
