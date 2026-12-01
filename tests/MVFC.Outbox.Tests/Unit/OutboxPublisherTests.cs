using System.Text.Json;
using FluentAssertions;
using MVFC.Outbox.Aggregates;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Publishing;
using MVFC.Outbox.Tests.Support;
using NSubstitute;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class OutboxPublisherTests
{
    private readonly IOutboxPersistence _persistence = Substitute.For<IOutboxPersistence>();

    private readonly AggregateRegistry _aggregates = new AggregateRegistry();

    private readonly FixedTimeProvider _clock = new FixedTimeProvider();

    private readonly OutboxOptions _options = TestData.Options();

    private readonly OutboxPublisher _sut;

    public OutboxPublisherTests()
    {
        _aggregates.Map<TestOrder, Guid>(x => x.Id, "order");
        _sut = new OutboxPublisher(_persistence, _aggregates, _options, _clock);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Should_snapshot_optional_project_and_attributes_for_single_and_batch_publications(bool batch)
    {
        // Arrange
        var first = TestData.Order();

        var second = new TestOrder(Guid.NewGuid(), "second");

        var attributes = new Dictionary<string, string>() { ["source"] = "checkout", ["trace-id"] = "trace-123" };

        IReadOnlyList<OutboxMessage>? staged = null;

        _persistence.StageAsync(Arg.Do<IReadOnlyList<OutboxMessage>>(messages => staged = messages), TestContext.Current.CancellationToken)
            .Returns(OutboxWriteState.Persisted);

        var original = batch ? _sut.ForEach([first, second]) : _sut.For(first);

        var publication = original.To(TestData.TopicId).WithProjectId("another-project").WithAttributes(attributes);

        attributes["source"] = "changed";

        // Act
        await publication.EnqueueAsync(TestContext.Current.CancellationToken);

        // Assert
        staged.Should().HaveCount(batch ? 2 : 1);
        staged.Should().OnlyContain(message => message.ProjectId == "another-project");

        foreach (var message in staged!)
            JsonSerializer.Deserialize<Dictionary<string, string>>(message.AttributesJson!).Should()
                .BeEquivalentTo(new Dictionary<string, string> { ["source"] = "checkout", ["trace-id"] = "trace-123" });
    }

    [Fact]
    public async Task Should_preserve_the_original_builder_and_allow_resetting_to_the_default_project()
    {
        // Arrange
        List<OutboxMessage> staged = [];

        _persistence.StageAsync(Arg.Do<IReadOnlyList<OutboxMessage>>(messages => staged.AddRange(messages)), TestContext.Current.CancellationToken)
            .Returns(OutboxWriteState.Persisted);

        var original = _sut.For(TestData.Order()).To(TestData.TopicId);

        var overridden = original.WithProjectId("another-project");

        // Act
        await original.EnqueueAsync(TestContext.Current.CancellationToken);
        await overridden.WithProjectId(null).WithAttributes(new Dictionary<string, string>()).EnqueueAsync(TestContext.Current.CancellationToken);

        // Assert
        staged.Should().HaveCount(2).And.OnlyContain(message => message.ProjectId == null);
        staged[0].AttributesJson.Should().BeNull();
        staged[1].AttributesJson.Should().Be("{}");
    }

    [Theory]
    [InlineData("")]
    [InlineData(" ")]
    [InlineData("\t")]
    public async Task Should_reject_an_empty_project_override_before_writing(string projectId)
    {
        // Arrange
        var request = new OutboxEnqueueRequest([TestData.Order()], [TestData.TopicId]) { ProjectId = projectId };

        // Act
        var act = async () => await _sut.EnqueueAsync(request, TestContext.Current.CancellationToken);

        // Assert
        await act.Should().ThrowAsync<ArgumentException>();
        await _persistence.DidNotReceive().StageAsync(Arg.Any<IReadOnlyList<OutboxMessage>>(), Arg.Any<CancellationToken>());
    }

    [Theory]
    [InlineData("", "value")]
    [InlineData(" ", "value")]
    [InlineData("source", null)]
    [InlineData("outbox-message-id", "forged")]
    [InlineData("outbox-topic-id", "forged")]
    [InlineData("aggregate-id", "forged")]
    [InlineData("aggregate-type", "forged")]
    [InlineData("schema-version", "forged")]
    public async Task Should_reject_invalid_or_reserved_attributes_before_writing(string key, string? value)
    {
        // Arrange
        var publication = _sut.For(TestData.Order()).To(TestData.TopicId)
            .WithAttributes(new Dictionary<string, string> { [key] = value! });

        // Act
        var act = async () => await publication.EnqueueAsync(TestContext.Current.CancellationToken);

        // Assert
        await act.Should().ThrowAsync<ArgumentException>();
        await _persistence.DidNotReceive().StageAsync(Arg.Any<IReadOnlyList<OutboxMessage>>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Should_allow_clearing_optional_attributes_and_reject_an_oversized_project_override()
    {
        // Arrange
        IReadOnlyList<OutboxMessage>? staged = null;

        _persistence.StageAsync(Arg.Do<IReadOnlyList<OutboxMessage>>(messages => staged = messages), TestContext.Current.CancellationToken)
            .Returns(OutboxWriteState.Persisted);

        var publication = _sut.For(TestData.Order()).To(TestData.TopicId)
            .WithAttributes(new Dictionary<string, string> { ["source"] = "checkout" });

        // Act
        await publication.WithAttributes(null).EnqueueAsync(TestContext.Current.CancellationToken);

        var invalid = async () => await publication.WithProjectId(new string('p', 257)).EnqueueAsync(TestContext.Current.CancellationToken);

        // Assert
        staged.Should().ContainSingle().Which.AttributesJson.Should().BeNull();
        await invalid.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task Should_snapshot_payload_and_identity_and_report_staged_writes()
    {
        // Arrange
        var order = TestData.Order();

        var messageId = Guid.NewGuid();

        IReadOnlyList<OutboxMessage>? staged = null;

        _persistence.StageAsync(Arg.Do<IReadOnlyList<OutboxMessage>>(x => staged = x), TestContext.Current.CancellationToken)
            .Returns(OutboxWriteState.Staged);

        // Act
        var receipt = await _sut.For(order).To(TestData.TopicId).WithPriority(7)
            .WithMessageIds(messageId).EnqueueAsync(TestContext.Current.CancellationToken);

        // Assert
        receipt.WriteState.Should().Be(OutboxWriteState.Staged);
        receipt.MessageIds.Should().Equal(messageId);
        staged.Should().ContainSingle();

        var message = staged![0];

        message.AggregateId.Should().Be(order.Id.ToString());
        message.AggregateType.Should().Be("order");
        message.TopicId.Should().Be(TestData.TopicId);
        message.Priority.Should().Be(7);
        message.Status.Should().Be(OutboxStatus.Pending);
        message.CreatedAtUtc.Should().Be(_clock.Now.UtcDateTime);
        message.ExpiresAtUtc.Should().BeNull();
        JsonSerializer.Deserialize<TestOrder>(message.Payload, JsonSerializerOptions.Web).Should().Be(order);
        message.Payload.Should().NotContain("orders-created");
    }

    [Fact]
    public async Task Should_stage_one_atomic_batch_with_default_priority()
    {
        // Arrange
        var orders = new[] { TestData.Order(), new TestOrder(Guid.NewGuid(), "second") };

        _persistence.StageAsync(Arg.Is<IReadOnlyList<OutboxMessage>>(x =>
            x.Count == 2 && x.All(m => m.Priority == 0) && x.Select(m => m.Id).Distinct().Count() == 2),
            TestContext.Current.CancellationToken).Returns(OutboxWriteState.Persisted);

        // Act
        var receipt = await _sut.ForEach(orders).To(TestData.TopicId).EnqueueAsync(TestContext.Current.CancellationToken);

        // Assert
        receipt.WriteState.Should().Be(OutboxWriteState.Persisted);
        receipt.MessageIds.Should().HaveCount(2);
        await _persistence.Received(1).StageAsync(Arg.Is<IReadOnlyList<OutboxMessage>>(x => x.Count == 2), TestContext.Current.CancellationToken);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1001)]
    public async Task Should_reject_invalid_batch_sizes_before_writing(int count)
    {
        // Arrange
        var request = new OutboxEnqueueRequest(Enumerable.Repeat<object>(TestData.Order(), count).ToArray(), [TestData.TopicId]);

        // Act
        var act = async () => await _sut.EnqueueAsync(request);

        // Assert
        await act.Should().ThrowAsync<ArgumentOutOfRangeException>();
        await _persistence.DidNotReceive().StageAsync(Arg.Any<IReadOnlyList<OutboxMessage>>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Should_validate_the_whole_batch_before_any_write()
    {
        // Arrange
        var request = new OutboxEnqueueRequest([TestData.Order(), null!], [TestData.TopicId]);

        // Act
        var act = async () => await _sut.EnqueueAsync(request);

        // Assert
        await act.Should().ThrowAsync<ArgumentException>();
        await _persistence.DidNotReceive().StageAsync(Arg.Any<IReadOnlyList<OutboxMessage>>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Should_reject_an_unknown_topic()
    {
        // Arrange
        var request = new OutboxEnqueueRequest([TestData.Order()], [Guid.NewGuid()]);

        // Act
        var act = async () => await _sut.EnqueueAsync(request);

        // Assert
        await act.Should().ThrowAsync<ArgumentException>();
    }

    [Theory]
    [InlineData("")]
    [InlineData(" ")]
    public async Task Should_reject_an_empty_aggregate_identity(string id)
    {
        // Arrange
        _aggregates.Map<string, string>(x => x, "text");

        // Act
        var act = async () => await _sut.For(id).To(TestData.TopicId).EnqueueAsync(TestContext.Current.CancellationToken);

        // Assert
        await act.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task Should_reject_an_oversized_aggregate_identity()
    {
        // Arrange
        _aggregates.Map<string, string>(x => x, "text");

        // Act
        var act = async () => await _sut.For(new string('x', 257)).To(TestData.TopicId).EnqueueAsync(TestContext.Current.CancellationToken);

        // Assert
        await act.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task Should_reject_a_payload_above_the_byte_limit()
    {
        // Arrange
        _options.MaximumPayloadBytes = 1;

        // Act
        var act = async () => await _sut.For(TestData.Order()).To(TestData.TopicId).EnqueueAsync(TestContext.Current.CancellationToken);

        // Assert
        await act.Should().ThrowAsync<ArgumentException>();
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    public async Task Should_reject_invalid_explicit_message_ids(int scenario)
    {
        // Arrange
        var id = Guid.NewGuid();

        Guid[][] ids = [[], [Guid.Empty, id], [id, id]];

        var request = new OutboxEnqueueRequest([TestData.Order(), TestData.Order()], [TestData.TopicId], MessageIds: ids[scenario]);

        // Act
        var act = async () => await _sut.EnqueueAsync(request);

        // Assert
        await act.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task Should_preserve_cancellation_before_writing()
    {
        // Arrange
        using var cancellation = new CancellationTokenSource();

        cancellation.Cancel();

        // Act
        var act = async () => await _sut.For(TestData.Order()).To(TestData.TopicId).EnqueueAsync(cancellation.Token);

        // Assert
        await act.Should().ThrowAsync<OperationCanceledException>();
        await _persistence.DidNotReceive().StageAsync(Arg.Any<IReadOnlyList<OutboxMessage>>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Should_reject_a_request_without_entities()
    {
        // Arrange
        var request = new OutboxEnqueueRequest(null!, [TestData.TopicId]);

        // Act
        var act = async () => await _sut.EnqueueAsync(request);

        // Assert
        await act.Should().ThrowAsync<ArgumentException>();
        await _persistence.DidNotReceive().StageAsync(Arg.Any<IReadOnlyList<OutboxMessage>>(), Arg.Any<CancellationToken>());
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    public async Task Should_reject_missing_empty_or_duplicate_topic_ids(int scenario)
    {
        // Arrange
        IReadOnlyList<Guid> topicIds = scenario switch
        {
            0 => null!,
            1 => [],
            _ => [TestData.TopicId, TestData.TopicId]
        };

        var request = new OutboxEnqueueRequest([TestData.Order()], topicIds);

        // Act
        var act = async () => await _sut.EnqueueAsync(request, TestContext.Current.CancellationToken);

        // Assert
        await act.Should().ThrowAsync<ArgumentException>();
        await _persistence.DidNotReceive().StageAsync(Arg.Any<IReadOnlyList<OutboxMessage>>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Should_stage_one_message_per_topic_for_the_same_entity()
    {
        // Arrange
        var secondTopic = Guid.NewGuid();

        _options.Topics[secondTopic] = "orders.audited";

        IReadOnlyList<OutboxMessage>? staged = null;

        _persistence.StageAsync(Arg.Do<IReadOnlyList<OutboxMessage>>(messages => staged = messages), TestContext.Current.CancellationToken)
            .Returns(OutboxWriteState.Persisted);

        var order = TestData.Order();

        // Act
        var receipt = await _sut.For(order).To(TestData.TopicId, secondTopic).EnqueueAsync(TestContext.Current.CancellationToken);

        // Assert
        receipt.MessageIds.Should().HaveCount(2);
        staged.Should().HaveCount(2);
        staged!.Select(x => x.TopicId).Should().Equal(TestData.TopicId, secondTopic);
        staged!.Should().OnlyContain(x => x.AggregateId == order.Id.ToString());
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    public async Task Should_validate_handler_routes_and_destination_kind_before_writing(int scenario)
    {
        // Arrange
        var route = Guid.Parse("a6d21ecc-9cd9-4486-8174-e7f3cae7acb8");

        if (scenario == 1)
            _options.HandlerRoutes.Add(route, "different-type");

        var request = new OutboxEnqueueRequest([TestData.Order()], [route])
        {
            DestinationKind = scenario == 2 ? (OutboxDestinationKind)99 : OutboxDestinationKind.Handler
        };

        // Act
        var act = async () => await _sut.EnqueueAsync(request, TestContext.Current.CancellationToken);

        // Assert
        await act.Should().ThrowAsync<ArgumentException>();
        await _persistence.DidNotReceive().StageAsync(Arg.Any<IReadOnlyList<OutboxMessage>>(), Arg.Any<CancellationToken>());
    }
}
