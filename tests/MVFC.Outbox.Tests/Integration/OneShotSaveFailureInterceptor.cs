using Microsoft.EntityFrameworkCore.Diagnostics;
using MVFC.Outbox.Messages;

namespace MVFC.Outbox.Tests.Integration;

internal sealed class OneShotSaveFailureInterceptor : SaveChangesInterceptor
{
    internal Guid TargetId { get; set; }

    internal Exception? Failure { get; set; }

    public override ValueTask<InterceptionResult<int>> SavingChangesAsync(
        DbContextEventData eventData, InterceptionResult<int> result, CancellationToken cancellationToken = default)
    {
        if (Failure is { } failure && eventData.Context!.ChangeTracker.Entries<OutboxMessage>()
            .Any(entry => entry.Entity.Id == TargetId && entry.Entity.Version > entry.OriginalValues.GetValue<long>(nameof(OutboxMessage.Version))))
        {
            Failure = null;
            throw failure;
        }

        return ValueTask.FromResult(result);
    }
}
