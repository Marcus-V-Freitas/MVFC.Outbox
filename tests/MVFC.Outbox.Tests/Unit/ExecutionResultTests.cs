using FluentAssertions;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Tests.Support;
using MVFC.Outbox.Transport;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class ExecutionResultTests
{
    [Fact]
    public async Task Should_preserve_a_success_returned_after_the_execution_token_was_signaled()
    {
        // Arrange
        var store = Substitute.For<IOutboxStore>();
        var transport = Substitute.For<IOutboxTransport>();
        ManualTimeProvider clock = new();
        var options = TestData.Options();
        var message = TestData.Message();
        message.LeaseToken = Guid.NewGuid();
        message.LeaseUntilUtc = clock.Now.UtcDateTime + options.LeaseDuration;
        store.ClaimAsync(Arg.Any<DateTime>(), Arg.Any<TimeSpan>(), Arg.Any<int>(), false, Arg.Any<CancellationToken>())
            .Returns(new[] { message });
        store.CompleteAsync(message.Id, message.LeaseToken.Value, Arg.Any<DateTime>(), Arg.Any<DateTime>(), Arg.Any<CancellationToken>()).Returns(true);
        transport.PublishAsync(message, Arg.Any<string>(), Arg.Any<CancellationToken>()).Returns(_ => new ValueTask(SucceedAsync()));
        async Task SucceedAsync()
        {
            var timeout = await clock.NextTimerAsync(TestContext.Current.CancellationToken);
            timeout.Fire();
        }
        OutboxDispatcher dispatcher = new(store, transport, options, clock, new(options, new Random(1)), NullLogger<OutboxDispatcher>.Instance);

        // Act
        var result = await dispatcher.DispatchAsync(cancellationToken: TestContext.Current.CancellationToken);

        // Assert
        result.Processed.Should().Be(1);
        await store.DidNotReceive().FailAsync(Arg.Any<Guid>(), Arg.Any<Guid>(), Arg.Any<DateTime>(), Arg.Any<DateTime>(),
            Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<CancellationToken>());
    }
}
