using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using MVFC.Outbox.Messages;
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
    public async Task Should_preserve_transport_success_when_its_execution_scope_disposal_fails()
    {
        // Arrange
        var logger = Substitute.For<ILogger<OutboxDispatcher>>();
        logger.IsEnabled(LogLevel.Error).Returns(true);
        await using ExecutionHarness harness = new(services =>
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

    [Fact]
    public async Task Should_observe_a_classifier_failure_without_interrupting_an_independent_message()
    {
        // Arrange
        await using ExecutionHarness harness = new();
        var invalid = TestData.Message();
        var independent = TestData.Message();
        await harness.StageAsync(invalid, independent);
        harness.Options.FailureClassifier = _ => throw new InvalidOperationException("invalid classifier");
        harness.Transport.PublishAsync(Arg.Is<OutboxMessage>(message => message.Id == invalid.Id), Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromException(new IOException("execution failed")));
        await using var scope = harness.Provider.CreateAsyncScope();

        // Act
        var result = await scope.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token);

        // Assert
        result.Processed.Should().Be(1);
        result.LostLeases.Should().Be(1);
        (await harness.ReadAsync(independent.Id)).Status.Should().Be(OutboxStatus.Processed);
    }
}
