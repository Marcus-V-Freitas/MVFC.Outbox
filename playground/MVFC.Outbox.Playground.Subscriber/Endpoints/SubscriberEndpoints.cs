using System.Collections.Concurrent;
using System.Text;
using MVFC.Outbox.Playground.Subscriber.Models;

namespace MVFC.Outbox.Playground.Subscriber.Endpoints;

public static class SubscriberEndpoints
{
    public static WebApplication MapSubscriberEndpoints(this WebApplication app)
    {
        var deliveries = new ConcurrentQueue<Delivery>();

        app.MapPost("/messages", (PushRequest request) =>
        {
            deliveries.Enqueue(new Delivery(request.Message.MessageId, request.Subscription,
                Encoding.UTF8.GetString(Convert.FromBase64String(request.Message.Data))));

            while (deliveries.Count > 100)
            {
                deliveries.TryDequeue(out _);
            }

            return Results.NoContent();
        });
        app.MapGet("/messages", () => deliveries.ToArray());

        return app;
    }
}
