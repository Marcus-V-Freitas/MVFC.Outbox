using FluentAssertions;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Tests.Support;
using NSubstitute;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class RetryAndAdministrationTests
{
    [Theory]
    [InlineData(1, 2500, 5000)]
    [InlineData(2, 5000, 10000)]
    [InlineData(100, 450000, 900000)]
    public void Should_bound_exponential_backoff_and_jitter(int attempt, int minimumMs, int maximumMs)
    {
        // Arrange
        RetryDelay sut = new(TestData.Options(), new Random(123));

        // Act
        var delay = sut.ForAttempt(attempt);

        // Assert
        delay.TotalMilliseconds.Should().BeInRange(minimumMs, maximumMs);
    }

    [Fact]
    public void Should_reject_nonpositive_retry_attempts()
    {
        // Arrange
        RetryDelay sut = new(TestData.Options(), new Random(123));

        // Act
        var act = () => sut.ForAttempt(0);

        // Assert
        act.Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public async Task Should_requeue_with_the_controlled_clock_and_validate_error_query_size()
    {
        // Arrange
        var store = Substitute.For<IOutboxStore>();
        FixedTimeProvider clock = new();
        OutboxAdministration sut = new(store, clock);
        var id = Guid.NewGuid();
        var token = TestContext.Current.CancellationToken;
        store.RequeueAsync(id, clock.Now.UtcDateTime, token).Returns(true);
        store.GetErrorsAsync(5, token).Returns(new[] { TestData.Message() });

        // Act
        var result = await sut.RequeueAsync(id, token);
        var errors = await sut.GetErrorsAsync(5, token);
        var invalid = () => sut.GetErrorsAsync(0, token);

        // Assert
        result.Should().BeTrue();
        errors.Should().ContainSingle();
        invalid.Should().Throw<ArgumentOutOfRangeException>();
    }
}
