using Microsoft.EntityFrameworkCore.Diagnostics;

namespace MVFC.Outbox.Tests.Support.Interceptors;

internal sealed class BeforeSaveInterceptor(Func<Task> beforeSave) : SaveChangesInterceptor
{
    private readonly Func<Task> _beforeSave = beforeSave;

    public override async ValueTask<InterceptionResult<int>> SavingChangesAsync(
        DbContextEventData eventData, InterceptionResult<int> result, CancellationToken cancellationToken = default)
    {
        await _beforeSave();

        return result;
    }
}
