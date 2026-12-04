using AutoBogus;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Messages;

namespace MVFC.Outbox.Tests.Support;

public static class TestData
{
    public static readonly Guid TopicId = Guid.Parse("78214bd7-451a-4896-88be-08d7fcfdc32a");

    public static TestOrder Order() => new AutoFaker<TestOrder>().UseSeed(1234).Generate();

    public static OutboxOptions Options() => new OutboxOptions() { Topics = new Dictionary<Guid, string> { [TopicId] = "orders-created" } };

    public static OutboxMessage Message(int priority = 0) => new OutboxMessage()
    {
        Id = Guid.NewGuid(),
        EventType = TopicId,
        AggregateId = "order-1",
        AggregateType = "order",
        MessageType = "order",
        Payload = "{\"id\":\"order-1\"}",
        Priority = priority,
        CreatedAtUtc = FixedTimeProvider.Initial.UtcDateTime,
        QueuedAtUtc = FixedTimeProvider.Initial.UtcDateTime,
        NextAttemptAtUtc = FixedTimeProvider.Initial.UtcDateTime
    };
}
