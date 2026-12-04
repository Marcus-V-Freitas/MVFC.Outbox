using FluentAssertions;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Tests.Support;
using Xunit;

namespace MVFC.Outbox.Tests.Integration;

[Collection("Infrastructure")]
public sealed class MessageSchemaTests(InfrastructureFixture fixture)
{
    private readonly InfrastructureFixture _fixture = fixture;

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private static DateTime Now => FixedTimeProvider.Initial.UtcDateTime;

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    [InlineData(ProviderKind.MongoDriver)]
    [InlineData(ProviderKind.MongoEntityFramework)]
    public async Task Should_track_the_latest_acquisition_without_changing_publication_identity(ProviderKind kind)
    {
        // Arrange
        await using var harness = await PersistenceHarness.CreateAsync(_fixture, kind);

        var message = TestData.Message();

        message.Attributes = "{\"source\":\"checkout\"}";
        await harness.StageAndCommitAsync(message);

        var pending = (await harness.ReadAsync()).Single();

        // Act
        var first = (await harness.Persistence.ClaimAsync(Now, TimeSpan.FromMinutes(2), 1, false, Token)).Single();

        var firstToken = first.LeaseToken!.Value;

        var execution = (IOutboxExecutionPersistence)harness.Persistence;

        var renewed = await execution.RenewAsync(first.Id, firstToken, Now.AddSeconds(1), TimeSpan.FromMinutes(2), Token);

        var afterRenewal = (await harness.ReadAsync()).Single();

        var failed = await harness.Persistence.FailAsync(first.Id, firstToken, Now.AddSeconds(2), Now.AddMinutes(1), "ExecutionTimeout", false, Token);

        var error = (await harness.ReadAsync()).Single();

        var requeued = await harness.Persistence.RequeueAsync(first.Id, Now.AddSeconds(3), Token);

        var pendingAgain = (await harness.ReadAsync()).Single();

        var second = (await harness.Persistence.ClaimAsync(Now.AddSeconds(4), TimeSpan.FromMinutes(2), 1, false, Token)).Single();

        var stale = await harness.Persistence.CompleteAsync(first.Id, firstToken, Now.AddSeconds(5), Now.AddDays(7), Token);

        var completed = await harness.Persistence.CompleteAsync(second.Id, second.LeaseToken!.Value, Now.AddSeconds(5), Now.AddDays(7), Token);

        var processed = (await harness.ReadAsync()).Single();

        // Assert
        pending.ClaimedAtUtc.Should().BeNull();
        renewed.Should().BeTrue();
        afterRenewal.ClaimedAtUtc.Should().Be(Now);
        failed.Should().BeTrue();
        error.RetryCount.Should().Be(1);
        error.Error.Should().Be("ExecutionTimeout");
        error.ClaimedAtUtc.Should().Be(Now);
        requeued.Should().BeTrue();
        pendingAgain.ClaimedAtUtc.Should().BeNull();
        pendingAgain.RetryCount.Should().Be(0);
        pendingAgain.Error.Should().BeNull();
        second.ClaimedAtUtc.Should().Be(Now.AddSeconds(4));
        stale.Should().BeFalse();
        completed.Should().BeTrue();
        processed.ClaimedAtUtc.Should().Be(Now.AddSeconds(4));
        processed.ProcessedAtUtc.Should().Be(Now.AddSeconds(5));
        processed.Status.Should().Be(OutboxStatus.Processed);
        processed.EventType.Should().Be(message.EventType);
        processed.AggregateId.Should().Be(message.AggregateId);
        processed.Attributes.Should().Be(message.Attributes);
        processed.Payload.Should().Be(message.Payload);
    }
}
