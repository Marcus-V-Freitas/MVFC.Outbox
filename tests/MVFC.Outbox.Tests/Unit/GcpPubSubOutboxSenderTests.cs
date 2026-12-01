using FluentAssertions;
using MVFC.Outbox.GcpPubSub;
using NSubstitute;
using Wolverine;
using Wolverine.Configuration;
using Wolverine.Runtime;
using Wolverine.Transports.Sending;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class GcpPubSubOutboxSenderTests
{
    [Theory]
    [InlineData(null)]
    [InlineData("another-project")]
    public async Task Should_not_start_publication_with_an_already_cancelled_token(string? projectId)
    {
        // Arrange
        var runtime = Substitute.For<IWolverineRuntime>();

        var original = Substitute.For<ISender>();

        var sender = new GcpPubSubOutboxSender(runtime, new GcpPubSubOutboxOptions() { ProjectId = "default-project" });

        using var stopping = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);

        stopping.Cancel();

        var envelope = new Envelope() { Destination = new Uri("pubsub://default-project/orders") };

        // Act
        var act = async () => await sender.SendAsync(envelope, original, projectId, stopping.Token);

        // Assert
        await act.Should().ThrowAsync<OperationCanceledException>();
        await original.DidNotReceive().SendAsync(Arg.Any<Envelope>());
    }

    [Fact]
    public async Task Should_use_the_existing_sender_when_the_project_override_is_omitted()
    {
        // Arrange
        var runtime = Substitute.For<IWolverineRuntime>();

        var endpoints = Substitute.For<IEndpointCollection>();

        runtime.Endpoints.Returns(endpoints);

        var original = Substitute.For<ISender>();

        var envelope = new Envelope() { Destination = new Uri("pubsub://default-project/orders") };

        var sender = new GcpPubSubOutboxSender(runtime, new GcpPubSubOutboxOptions() { ProjectId = "default-project" });

        // Act
        await sender.SendAsync(envelope, original, null, TestContext.Current.CancellationToken);

        // Assert
        await original.Received(1).SendAsync(envelope);
        endpoints.DidNotReceive().EndpointFor(Arg.Any<Uri>());
    }

    [Fact]
    public async Task Should_reject_a_project_override_when_the_configured_sender_is_not_pubsub()
    {
        // Arrange
        var runtime = Substitute.For<IWolverineRuntime>();

        var endpoints = Substitute.For<IEndpointCollection>();

        runtime.Endpoints.Returns(endpoints);

        var original = Substitute.For<ISender>();

        original.Destination.Returns(new Uri("local://orders"));

        var envelope = new Envelope() { Destination = new Uri("pubsub://another-project/orders") };

        var sender = new GcpPubSubOutboxSender(runtime, new GcpPubSubOutboxOptions() { ProjectId = "default-project" });

        // Act
        var act = async () => await sender.SendAsync(envelope, original, "another-project", TestContext.Current.CancellationToken);

        // Assert
        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*configured Pub/Sub endpoint*");
        await original.DidNotReceive().SendAsync(Arg.Any<Envelope>());
    }
}
