using FluentAssertions;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.Tests.Support;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class ExecutionConfigurationTests
{
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    [InlineData(6)]
    [InlineData(7)]
    public void Should_reject_invalid_execution_budgets(int scenario)
    {
        // Arrange
        var options = TestData.Options();

        options.LeaseDuration = TimeSpan.FromMinutes(2);

        Action<OutboxOptions>[] invalidate =
        [
            value => value.ConfirmationRetryAttempts = 0,
            value => value.CleanupBatchesPerCycle = 0,
            value => value.LeaseRenewalInterval = TimeSpan.Zero,
            value => value.LeaseRenewalInterval = value.LeaseDuration,
            value => value.ClockSkewTolerance = TimeSpan.FromSeconds(-1),
            value => value.ShutdownDrainTimeout = TimeSpan.Zero,
            value => value.InfrastructureBackoffMax = TimeSpan.Zero,
            value => value.IdlePollMax = TimeSpan.Zero,
        ];

        invalidate[scenario](options);

        // Act
        var act = options.Validate;

        // Assert
        act.Should().Throw<InvalidOperationException>();
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(120)]
    public void Should_ignore_the_heartbeat_interval_when_renewal_is_disabled(int seconds)
    {
        // Arrange
        var options = TestData.Options();

        options.LeaseDuration = TimeSpan.FromMinutes(2);

        options.EnableLeaseRenewal = false;
        options.LeaseRenewalInterval = TimeSpan.FromSeconds(seconds);

        // Act
        var act = options.Validate;

        // Assert
        act.Should().NotThrow();
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public void Should_preserve_fixed_lease_and_clock_validation_when_renewal_is_disabled(int scenario)
    {
        // Arrange
        var options = TestData.Options();

        options.LeaseDuration = TimeSpan.FromMinutes(2);

        options.EnableLeaseRenewal = false;
        options.HandlerRoutes.Add(Guid.NewGuid(), "order");

        Action<OutboxOptions>[] invalidate =
        [
            value => value.ClockSkewTolerance = TimeSpan.FromSeconds(-1),
            value => value.ClockSkewTolerance = (value.LeaseDuration - value.ConfirmationTimeout) / 2,
            value => value.PublishTimeout = value.LeaseDuration - value.ConfirmationTimeout,
            value => value.HandlerTimeout = value.LeaseDuration - value.ConfirmationTimeout,
        ];

        invalidate[scenario](options);

        // Act
        var act = options.Validate;

        // Assert
        act.Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public void Should_allow_long_execution_only_when_automatic_renewal_is_enabled()
    {
        // Arrange
        var options = TestData.Options();

        options.LeaseDuration = TimeSpan.FromMinutes(2);

        options.PublishTimeout = options.LeaseDuration * 2;
        options.HandlerRoutes.Add(Guid.NewGuid(), "order");
        options.HandlerTimeout = options.LeaseDuration * 2;

        // Act
        var enabled = options.Validate;

        enabled.Should().NotThrow();
        options.EnableLeaseRenewal = false;

        var disabled = options.Validate;

        // Assert
        disabled.Should().Throw<InvalidOperationException>();
    }
}
