namespace MVFC.Outbox.Playground.Subscriber.Models;

public sealed record Delivery(string MessageId, string Subscription, string Payload);
