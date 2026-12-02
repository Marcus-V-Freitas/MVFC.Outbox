using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;

namespace MVFC.Outbox.LoadBenchmarks;

/// <summary>Counts EF optimistic concurrency events, including rejected acquisition candidates.</summary>
internal sealed class ConcurrencyCounter : IObserver<DiagnosticListener>, IObserver<KeyValuePair<string, object?>>, IDisposable
{
    private readonly ConcurrentBag<IDisposable> _subscriptions = new ConcurrentBag<IDisposable>();

    private readonly IDisposable _listeners;

    private long _count;

    private long _saveConcurrencyFailures;

    private readonly StageMeasurements _stages;

    internal ConcurrencyCounter(StageMeasurements stages)
    {
        _stages = stages;
        _listeners = DiagnosticListener.AllListeners.Subscribe(this);
    }

    internal long Count => Interlocked.Read(ref _count);

    internal long SaveConcurrencyFailures => Interlocked.Read(ref _saveConcurrencyFailures);

    public void OnNext(DiagnosticListener listener)
    {
        if (string.Equals(listener.Name, "Microsoft.EntityFrameworkCore", StringComparison.Ordinal))
        {
            _subscriptions.Add(listener.Subscribe(this, name => string.Equals(name, CoreEventId.OptimisticConcurrencyException.Name, StringComparison.Ordinal) ||
                string.Equals(name, RelationalEventId.CommandExecuted.Name, StringComparison.Ordinal) ||
                string.Equals(name, CoreEventId.SaveChangesFailed.Name, StringComparison.Ordinal)));
        }
    }

    public void OnNext(KeyValuePair<string, object?> value)
    {
        if (value.Value is CommandExecutedEventData command)
        {
            var operation = command.Command.CommandText.TrimStart().Split(' ', '\r', '\n')[0];

            _stages.Record($"sql.{operation}", command.Duration.TotalMilliseconds);
        }
        else if (value.Value is DbContextErrorEventData error)
        {
            if (error.Exception is DbUpdateConcurrencyException)
            {
                Interlocked.Increment(ref _saveConcurrencyFailures);
            }
        }
        else
        {
            Interlocked.Increment(ref _count);
        }
    }

    public void OnError(Exception error) { }

    public void OnCompleted() { }

    public void Dispose()
    {
        _listeners.Dispose();

        foreach (var subscription in _subscriptions)
        {
            subscription.Dispose();
        }
    }
}
