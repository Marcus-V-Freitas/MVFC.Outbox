using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Tests.Support;
using MVFC.Outbox.Transport;
using NSubstitute;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class ExecutionDisposalTests
{
    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Should_reject_an_unreserved_message_without_executing_or_confirming_it()
    {
        // Arrange
        var message = TestData.Message();

        var persistence = Substitute.For<IOutboxPersistence, IOutboxExecutionPersistence>();

        persistence.ClaimAsync(
            Arg.Is<DateTime>(now => now == FixedTimeProvider.Initial.UtcDateTime),
            Arg.Is<TimeSpan>(duration => duration == TimeSpan.FromSeconds(30)),
            Arg.Is<int>(count => count == 2),
            false,
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns([message]);

        await using var harness = new ExecutionHarness(services => services.AddSingleton(persistence));

        await using var scope = harness.Provider.CreateAsyncScope();

        // Act
        var result = await scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token);

        // Assert
        result.LostLeases.Should().Be(1);
        result.Processed.Should().Be(0);
        result.Failed.Should().Be(0);
        harness.Transport.ReceivedCalls().Should().BeEmpty();
        persistence.ReceivedCalls().Should().NotContain(call => call.GetMethodInfo().Name == nameof(IOutboxPersistence.CompleteAsync) ||
            call.GetMethodInfo().Name == nameof(IOutboxPersistence.FailAsync));
    }

    [Fact]
    public async Task Should_preserve_transport_success_when_its_execution_scope_disposal_fails()
    {
        // Arrange
        var logger = Substitute.For<ILogger<OutboxDispatcher>>();

        logger.IsEnabled(LogLevel.Error).Returns(true);

        await using var harness = new ExecutionHarness(services =>
        {
            services.AddScoped<IOutboxTransport, DisposalFailingTransport>();
            services.AddSingleton(logger);
        });

        var message = TestData.Message();

        await harness.StageAsync(message);

        await using var scope = harness.Provider.CreateAsyncScope();

        // Act
        var result = await scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token);

        // Assert
        result.Processed.Should().Be(1);
        (await harness.ReadAsync(message.Id)).Status.Should().Be(OutboxStatus.Processed);

        var log = logger.ReceivedCalls().Should().ContainSingle(call => call.GetMethodInfo().Name == nameof(ILogger.Log)).Subject.GetArguments();

        ((EventId)log[1]!).Id.Should().Be(1004);
        log[2]!.ToString().Should().Contain(message.Id.ToString());
    }

    [Theory]
    [InlineData(0)]
    [InlineData(9)]
    public async Task Should_persist_the_original_failure_when_the_classifier_throws_without_interrupting_an_independent_message(int attempts)
    {
        // Arrange
        var logger = Substitute.For<ILogger<OutboxDispatcher>>();

        logger.IsEnabled(LogLevel.Error).Returns(true);

        await using var harness = new ExecutionHarness(services => services.AddSingleton(logger));

        var invalid = TestData.Message();

        invalid.Attempts = attempts;

        var independent = TestData.Message();

        await harness.StageAsync(invalid, independent);

        var classifierFailure = new InvalidOperationException("invalid classifier");

        var executionFailure = new IOException("execution failed");

        Exception? classified = null;

        harness.Options.FailureClassifier = exception =>
        {
            classified = exception;
            throw classifierFailure;
        };
        harness.Transport.PublishAsync(
            Arg.Is<OutboxMessage>(message => message.Id == invalid.Id),
            Arg.Is<string>(topic => topic == "orders-created"),
            Arg.Is<CancellationToken>(token => token.CanBeCanceled && !token.IsCancellationRequested))
            .Returns(ValueTask.FromException(executionFailure));

        await using var scope = harness.Provider.CreateAsyncScope();

        // Act
        var result = await scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token);

        // Assert
        result.Processed.Should().Be(1);
        result.Failed.Should().Be(1);
        result.LostLeases.Should().Be(0);
        classified.Should().BeSameAs(executionFailure);

        var saved = await harness.ReadAsync(invalid.Id);

        saved.Status.Should().Be(OutboxStatus.Error);
        saved.LastErrorCode.Should().Be(nameof(IOException));
        saved.Attempts.Should().Be(attempts + 1);
        saved.IsTerminal.Should().Be(attempts + 1 == harness.Options.MaximumAttempts);
        saved.NextAttemptAtUtc.Should().BeAfter(harness.Clock.Now.UtcDateTime);
        saved.LeaseToken.Should().BeNull();
        saved.ExpiresAtUtc.Should().BeNull();
        (await harness.ReadAsync(independent.Id)).Status.Should().Be(OutboxStatus.Processed);

        var log = logger.ReceivedCalls().Should().ContainSingle(call => call.GetMethodInfo().Name == nameof(ILogger.Log)).Subject.GetArguments();

        log[3].Should().BeSameAs(classifierFailure);
        log[2]!.ToString().Should().Contain(invalid.Id.ToString()).And.NotContain(invalid.Payload);
    }
}
