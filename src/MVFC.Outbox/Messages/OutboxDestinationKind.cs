namespace MVFC.Outbox.Messages;

/// <summary>The durable execution destination; a handler task never falls back to a broker.</summary>
public enum OutboxDestinationKind
{
    Transport = 0,
    Handler = 1,
}
