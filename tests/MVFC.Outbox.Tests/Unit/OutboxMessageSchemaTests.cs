using System.Text.Json;
using FluentAssertions;
using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using MVFC.Outbox.Messages;
using MVFC.Outbox.MongoDB;
using MVFC.Outbox.Tests.Support;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class OutboxMessageSchemaTests
{
    private static readonly string[] _requiredFields =
    [
        "_id", "AggregateId", "AggregateType", "Attributes", "ClaimedAtUtc", "CreatedAtUtc",
        "Error", "EventType", "Payload", "ProcessedAtUtc", "RetryCount", "Status"
    ];

    private static readonly string[] _previousBsonFields = ["TopicId", "AttributesJson", "Attempts", "LastErrorCode"];

    private static readonly string[] _previousJsonFields = ["topicId", "attributesJson", "attempts", "lastErrorCode"];

    [Fact]
    public void Should_store_the_requested_field_names_and_preserve_numeric_and_guid_representations()
    {
        // Arrange
        MongoOutboxSerialization.Register();

        var message = TestData.Message();

        message.Attributes = "{\"source\":\"checkout\"}";
        message.ClaimedAtUtc = FixedTimeProvider.Initial.UtcDateTime;
        message.RetryCount = 2;
        message.Error = "ExecutionTimeout";
        message.Status = OutboxStatus.Error;

        // Act
        var document = message.ToBsonDocument();

        var restored = BsonSerializer.Deserialize<OutboxMessage>(document);

        // Assert
        document.Names.Should().Contain(_requiredFields);
        document.Names.Should().NotContain(_previousBsonFields);
        document["_id"].AsGuid.Should().Be(message.Id);
        document["EventType"].AsGuid.Should().Be(message.EventType);
        document["Status"].BsonType.Should().Be(BsonType.Int32);
        document["RetryCount"].AsInt32.Should().Be(2);
        document["ClaimedAtUtc"].ToUniversalTime().Should().Be(message.ClaimedAtUtc!.Value);
        restored.Should().BeEquivalentTo(message);
    }

    [Fact]
    public void Should_expose_the_same_names_in_api_json_and_keep_unclaimed_messages_nullable()
    {
        // Arrange
        var message = TestData.Message();

        // Act
        var json = JsonSerializer.SerializeToElement(message, JsonSerializerOptions.Web);

        // Assert
        json.GetProperty("eventType").GetGuid().Should().Be(message.EventType);
        json.GetProperty("claimedAtUtc").ValueKind.Should().Be(JsonValueKind.Null);
        json.GetProperty("attributes").ValueKind.Should().Be(JsonValueKind.Null);
        json.GetProperty("error").ValueKind.Should().Be(JsonValueKind.Null);
        json.GetProperty("retryCount").GetInt32().Should().Be(0);
        json.GetProperty("status").GetInt32().Should().Be(0);
        json.EnumerateObject().Select(property => property.Name).Should()
            .NotContain(_previousJsonFields);
    }
}
