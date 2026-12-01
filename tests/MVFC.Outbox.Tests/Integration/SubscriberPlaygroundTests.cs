using System.Globalization;
using System.Net;
using System.Net.Http.Json;
using System.Text;
using FluentAssertions;
using Sample = MVFC.Outbox.Playground.Subscriber;
using MVFC.Outbox.Playground.Subscriber.Models;
using Microsoft.AspNetCore.Mvc.Testing;
using Xunit;

namespace MVFC.Outbox.Tests.Integration;

public sealed class SubscriberPlaygroundTests
{
    [Fact]
    public async Task Should_decode_push_deliveries_acknowledge_them_and_keep_only_the_last_hundred()
    {
        // Arrange
        using WebApplicationFactory<Sample.Program> factory = new();
        using var client = factory.CreateClient();
        var token = TestContext.Current.CancellationToken;

        // Act
        for (var index = 0; index < 101; index++)
        {
            var message = new PushMessage(index.ToString(CultureInfo.InvariantCulture), Convert.ToBase64String(Encoding.UTF8.GetBytes("{\"id\":42}")));
            using var response = await client.PostAsJsonAsync("/messages",
                new PushRequest(message, "projects/outbox-playground/subscriptions/orders-created-observer"), token);
            response.StatusCode.Should().Be(HttpStatusCode.NoContent);
        }
        var deliveries = await client.GetFromJsonAsync<Delivery[]>("/messages", token);

        // Assert
        deliveries.Should().HaveCount(100);
        deliveries![0].MessageId.Should().Be("1");
        deliveries[^1].MessageId.Should().Be("100");
        deliveries.Should().OnlyContain(delivery => delivery.Payload == "{\"id\":42}" &&
            delivery.Subscription.EndsWith("orders-created-observer"));
        (await client.GetAsync("/health/ready", token)).EnsureSuccessStatusCode();
        (await client.GetAsync("/openapi/v1.json", token)).EnsureSuccessStatusCode();
        (await client.GetAsync("/scalar/v1", token)).EnsureSuccessStatusCode();
    }
}
