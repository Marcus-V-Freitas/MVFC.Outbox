using FluentAssertions;
using JasperFx.Events.EventModeling;
using MVFC.Outbox.GcpPubSub;
using MVFC.Outbox.GcpPubSub.Extensions;
using MVFC.Outbox.Wolverine;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class EventModelDiscoveryTests
{
    [Theory]
    [InlineData(typeof(GcpPubSubOutboxExtensions))]
    [InlineData(typeof(WolverineOutboxTransport))]
    public void Should_discover_no_event_model_definitions_in_transport_assemblies(Type transportType)
    {
        // Arrange
        ServiceCollection services = new();

        // Act
        var result = services.AddDiscoveredEventModels(transportType.Assembly);
        using var provider = services.BuildServiceProvider();

        // Assert
        result.Should().BeSameAs(services);
        provider.GetServices<IEventModelDefinitionSource>().Should().BeEmpty();
    }
}
