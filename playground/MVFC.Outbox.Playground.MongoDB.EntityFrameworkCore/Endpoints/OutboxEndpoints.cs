using Microsoft.EntityFrameworkCore;
using MVFC.Outbox.Messages;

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
