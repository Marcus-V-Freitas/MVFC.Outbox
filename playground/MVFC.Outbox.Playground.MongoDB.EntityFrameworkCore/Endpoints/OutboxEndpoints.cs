using MVFC.Outbox.Messages;
using Microsoft.EntityFrameworkCore;

namespace MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore.Endpoints;

public static class OutboxEndpoints
{
    public static WebApplication MapOutboxEndpoints(this WebApplication app)
    {
        app.MapGet("/outbox", async (ApplicationDbContext database, CancellationToken cancellationToken) =>
            await database.Set<OutboxMessage>().AsNoTracking().ToListAsync(cancellationToken));

        return app;
    }
}
