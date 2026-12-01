using FluentAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Publishing;
using MVFC.Outbox.Tests.Support;
using MVFC.Outbox.Transport;
using NSubstitute;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class PersistenceConfigurationTests
{
    [Fact]
    public async Task Should_publish_without_execution_capabilities_in_producer_only_mode()
    {
        // Arrange
        var services = new ServiceCollection();

        services.AddOutbox(new ConfigurationBuilder().Build(), outbox =>
        {
            outbox.Options.Topics = TestData.Options().Topics;
            outbox.ProducerOnly()
                .UsePersistence<ProducerPersistence>()
                .MapAggregate<TestOrder, Guid>(order => order.Id, "order");
        });

        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });

        await using var scope = provider.CreateAsyncScope();

        var order = TestData.Order();

        // Act
        var receipt = await scope.ServiceProvider.GetRequiredService<IOutboxPublisher>()
            .For(order).To(TestData.TopicId).EnqueueAsync(TestContext.Current.CancellationToken);

        // Assert
        receipt.WriteState.Should().Be(OutboxWriteState.Persisted);
        scope.ServiceProvider.GetRequiredService<IOutboxPersistence>().Should().BeOfType<ProducerPersistence>()
            .Which.Messages.Should().ContainSingle().Which.AggregateId.Should().Be(order.Id.ToString());
        provider.GetServices<IHostedService>().Should().BeEmpty();
    }

    [Fact]
    public void Should_reject_consumer_mode_without_execution_capabilities_during_registration()
    {
        // Arrange
        var services = new ServiceCollection();

        services.AddSingleton(Substitute.For<IOutboxTransport>());

        // Act
        var act = () => services.AddOutbox(new ConfigurationBuilder().Build(), outbox =>
        {
            outbox.Options.Topics = TestData.Options().Topics;
            outbox.ConsumerProducer().UsePersistence<ProducerPersistence>();
        });

        // Assert
        act.Should().Throw<InvalidOperationException>().WithMessage("*IOutboxExecutionPersistence*");
    }

    [Fact]
    public void Should_reject_manual_dispatch_without_execution_capabilities()
    {
        // Arrange
        var services = new ServiceCollection();

        services.AddOutbox(new ConfigurationBuilder().Build(), outbox =>
        {
            outbox.Options.Topics = TestData.Options().Topics;
            outbox.ProducerOnly().UsePersistence<ProducerPersistence>();
        });

        using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });

        using var scope = provider.CreateScope();

        // Act
        var act = () => scope.ServiceProvider.GetRequiredService<OutboxDispatcher>();

        // Assert
        act.Should().Throw<InvalidOperationException>().WithMessage("*IOutboxExecutionPersistence*");
    }
}
