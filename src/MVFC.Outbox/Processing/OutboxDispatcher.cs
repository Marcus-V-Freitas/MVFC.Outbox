using System.Diagnostics;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Diagnostics;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Processing.Dispatching;
using MVFC.Outbox.Processing.Execution;

namespace MVFC.Outbox.Processing;

public sealed class OutboxDispatcher
{
    private readonly IOutboxExecutionPersistence _persistence;

    private readonly ProcessingContext _context;

    private readonly OutboxMessageProcessor _processor;

    public OutboxDispatcher(
        IOutboxExecutionPersistence persistence, IServiceScopeFactory scopes, OutboxOptions options,
        TimeProvider clock, RetryDelay retryDelay, ILogger<OutboxDispatcher> logger)
        : this(persistence, new ProcessingContext(options, clock, retryDelay, logger, scopes))
    {
    }

    internal OutboxDispatcher(
        IOutboxExecutionPersistence persistence, ProcessingContext context)
    {
        _persistence = persistence;
        _context = context;

        var delivery = new OutboxDelivery(context);

        _processor = new OutboxMessageProcessor(context, delivery, persistence.GetType().Name);
    }

    public async ValueTask<OutboxDispatchResult> DispatchAsync(bool retriesFirst = false, CancellationToken cancellationToken = default)
    {
        using var activity = OutboxTelemetry.ActivitySource.StartActivity("outbox.dispatch");

        var request = new DispatchRequest(retriesFirst,
            _context.Options.MaxDegreeOfParallelism ?? _context.Options.BatchSize, _context.Options.BatchSize);

        return await DispatchAvailableAsync(request, cancellationToken).ConfigureAwait(false);
    }

    internal ValueTask<OutboxDispatchResult> DispatchSingleAsync(bool retriesFirst, CancellationToken token) =>
        DispatchAvailableAsync(new DispatchRequest(retriesFirst, 1, 1), token);

    private async ValueTask<OutboxDispatchResult> DispatchAvailableAsync(DispatchRequest request, CancellationToken token)
    {
        var cycle = new DispatchCycle(request);

        var execution = new OutboxExecution(_context, _processor);

        while (cycle.HasWork(token))
        {
            if (cycle.CanStartMessages(token))
                await StartMessagesAsync(cycle, execution, token).ConfigureAwait(false);

            if (cycle.Active.Count == 0)
                break;

            var result = await WaitForNextAsync(cycle).ConfigureAwait(false);

            cycle.Record(result);
        }

        if (cycle.ReservationFailure is not null)
            ExceptionDispatchInfo.Capture(cycle.ReservationFailure).Throw();

        token.ThrowIfCancellationRequested();

        return cycle.Total;
    }

    private async ValueTask StartMessagesAsync(DispatchCycle cycle, OutboxExecution execution, CancellationToken token)
    {
        var capacity = cycle.AvailableCount;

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

    private static async Task<OutboxDispatchResult> WaitForNextAsync(DispatchCycle cycle)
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
            var claimScope = _context.Scopes.CreateAsyncScope();

            await using var disposal = claimScope.ConfigureAwait(false);

            var claimPersistence = claimScope.ServiceProvider.GetRequiredService<IOutboxPersistence>();

            messages = await claimPersistence.ClaimAsync(_context.Clock.GetUtcNow().UtcDateTime - _context.Options.ClockSkewTolerance,
                _context.Options.LeaseDuration, count, retriesFirst, token).ConfigureAwait(false);
        }
        finally
        {
            OutboxTelemetry.PersistenceDuration.Record(Stopwatch.GetElapsedTime(started).TotalSeconds,
                new KeyValuePair<string, object?>("provider", _persistence.GetType().Name), new KeyValuePair<string, object?>("operation", "claim"));
        }

        return messages;
    }
}
