namespace MVFC.Outbox.Playground.Subscriber.Models;

public sealed record PushRequest(PushMessage Message, string Subscription);
