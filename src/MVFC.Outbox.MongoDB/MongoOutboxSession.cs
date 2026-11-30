using MongoDB.Driver;

namespace MVFC.Outbox.MongoDB;

/// <summary>Enlists application and Outbox writes into the caller-owned MongoDB transaction.</summary>
public sealed class MongoOutboxSession
{
    public IClientSessionHandle? Current { get; private set; }

    public void Enlist(IClientSessionHandle session)
    {
        ArgumentNullException.ThrowIfNull(session);

        if (!session.IsInTransaction)
            throw new InvalidOperationException("Begin a MongoDB transaction before enlisting.");

        Current = session;
    }
}
