using FluentAssertions;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Tests.Support;
using MVFC.Outbox.Wolverine;
using NSubstitute;
using Wolverine.Configuration;
using Wolverine.Runtime;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class WolverineTransportTests
{
    [Fact]
    public void Should_preserve_legacy_resolvers_and_reject_overrides_they_do_not_support()
    {
        // Arrange
        IOutboxEndpointResolver resolver = new LegacyEndpointResolver();

        // Act
        var destination = resolver.Resolve("orders", null);
        var unsupported = () => resolver.Resolve("orders", "another-project");

        // Assert
        destination.Should().Be(new Uri("local://orders"));
        unsupported.Should().Throw<NotSupportedException>();
    }

    [Fact]
    public async Task Should_reject_an_endpoint_that_cannot_confirm_the_broker_publication()
    {
        // Arrange
        var runtime = Substitute.For<IWolverineRuntime>();
        var endpoints = Substitute.For<IOutboxEndpointResolver>();
        var collection = Substitute.For<IEndpointCollection>();
        runtime.Endpoints.Returns(collection);
        endpoints.Resolve("orders", null).Returns(new Uri("local://orders"));
        WolverineOutboxTransport transport = new(runtime, endpoints);

        // Act
        var act = async () => await transport.PublishAsync(TestData.Message(), "orders", TestContext.Current.CancellationToken);

        // Assert
        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*confirmed inline sender*");
    }
}
