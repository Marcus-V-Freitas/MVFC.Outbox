using FluentAssertions;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Tests.Support;
using MVFC.Outbox.Transport;
using NSubstitute;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class ExecutionResultTests
{
    [Fact]
    public async Task Should_preserve_a_success_returned_after_the_execution_token_was_signaled()
    {
        // Arrange
        var persistence = Substitute.For<IOutboxExecutionPersistence>();

        var transport = Substitute.For<IOutboxTransport>();

        var clock = new ManualTimeProvider();

        var options = TestData.Options();

        options.EnableLeaseRenewal = false;
        options.ConfirmationRetryAttempts = 1;

        var message = TestData.Message();

        message.LeaseToken = Guid.NewGuid();
        message.LeaseUntilUtc = clock.Now.UtcDateTime + options.LeaseDuration;
        persistence.ReadExecutionAsync(message.Id, Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested)).Returns(message);
        persistence.ClaimAsync(
            Arg.Is<DateTime>(now => now == clock.Now.UtcDateTime),
            Arg.Is<TimeSpan>(duration => duration == options.LeaseDuration),
            Arg.Is<int>(count => count == Math.Min(options.BatchSize, options.MaxDegreeOfParallelism ?? 5)),
            false,
            Arg.Is<CancellationToken>(token => token == TestContext.Current.CancellationToken))
            .Returns(new[] { message });
        persistence.CompleteAsync(
            message.Id,
            message.LeaseToken.Value,
            Arg.Is<DateTime>(now => now == clock.Now.UtcDateTime),
            Arg.Is<DateTime>(expires => expires == clock.Now.UtcDateTime + options.ProcessedRetention),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(true);
        transport.PublishAsync(
            message,
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(_ => new ValueTask(SucceedAsync()));
        async Task SucceedAsync()
        {
            var timeout = await clock.NextTimerAsync(TestContext.Current.CancellationToken);

            timeout.Fire();
        }

        using var factory = new DispatcherFactory();

        var dispatcher = factory.Create(persistence, transport, options, clock);

        // Act
        var result = await dispatcher.DispatchAsync(cancellationToken: TestContext.Current.CancellationToken);

        // Assert
        result.Processed.Should().Be(1);
        await persistence.DidNotReceive().FailAsync(Arg.Any<Guid>(), Arg.Any<Guid>(), Arg.Any<DateTime>(), Arg.Any<DateTime>(),
            Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<CancellationToken>());
    }
}
