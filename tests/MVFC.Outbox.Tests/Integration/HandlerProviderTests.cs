using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Publishing;
using Xunit;

namespace MVFC.Outbox.Tests.Integration;

[Collection("Infrastructure")]
public sealed class HandlerProviderTests(InfrastructureFixture fixture)
{
    private readonly InfrastructureFixture _fixture = fixture;

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoDriver)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Should_persist_the_handler_destination_and_execute_the_typed_snapshot(ProviderKind kind)
    {
        // Arrange
        var token = TestContext.Current.CancellationToken;

        await using var harness = await PersistenceHarness.CreateAsync(_fixture, kind);

        var entity = new BusinessRecord { Id = "customer-order-123", Name = "committed snapshot" };

        var id = Guid.NewGuid();

        var route = Guid.Parse("a6d21ecc-9cd9-4486-8174-e7f3cae7acb8");

        await harness.Services.GetRequiredService<IOutboxPublisher>()
            .For(entity).ToHandler(route).WithMessageIds(id).EnqueueAsync(token);

        if (kind != ProviderKind.MongoDriver)
            await harness.Context.SaveChangesAsync(token);

        // Act
        await using var worker = harness.NewScope();

        var result = await worker.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: token);

        // Assert
        result.Processed.Should().Be(1);

        var persisted = (await harness.ReadAsync()).Single();

        persisted.Id.Should().Be(id);
        persisted.DestinationKind.Should().Be(OutboxDestinationKind.Handler);
        persisted.Status.Should().Be(OutboxStatus.Processed);

        var call = harness.Services.GetRequiredService<BusinessHandlerProbe>().Calls.Should().ContainSingle().Subject;

        call.MessageId.Should().Be(id);
        call.Message.Should().BeEquivalentTo(entity);
    }
}
