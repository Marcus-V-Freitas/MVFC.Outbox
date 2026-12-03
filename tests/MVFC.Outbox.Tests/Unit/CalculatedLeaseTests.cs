using FluentAssertions;
using MVFC.Outbox.Tests.Support;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class CalculatedLeaseTests
{
    [Fact]
    public void Should_keep_the_default_lease_and_recalculate_after_timeout_changes()
    {
        // Arrange
        var options = TestData.Options();

        // Act
        var initial = options.LeaseDuration;

        options.PublishTimeout = TimeSpan.FromMinutes(3);

        var adjusted = options.LeaseDuration;

        // Assert
        initial.Should().Be(TimeSpan.FromMinutes(2));
        adjusted.Should().Be(TimeSpan.FromSeconds(380));
        options.Advanced.LeaseDuration.Should().BeNull();
        options.Validate();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Should_include_configured_handlers_and_clock_margin(bool renewal)
    {
        // Arrange
        var options = TestData.Options();

        options.HandlerRoutes[TestData.TopicId] = "order";
        options.HandlerTimeout = TimeSpan.FromMinutes(3);
        options.Advanced.ClockSkewTolerance = TimeSpan.FromSeconds(2);
        options.Advanced.EnableLeaseRenewal = renewal;

        // Act
        var duration = options.LeaseDuration;

        // Assert
        duration.Should().Be(TimeSpan.FromSeconds(388));
        options.Validate();
    }

    [Fact]
    public void Should_ignore_handler_timeout_when_no_handler_route_exists()
    {
        // Arrange
        var options = TestData.Options();

        options.HandlerTimeout = TimeSpan.FromMinutes(20);

        // Act
        var duration = options.LeaseDuration;

        // Assert
        duration.Should().Be(TimeSpan.FromMinutes(2));
    }

    [Fact]
    public void Should_allow_a_custom_heartbeat_to_extend_the_calculated_lease()
    {
        // Arrange
        var options = TestData.Options();

        options.Advanced.LeaseRenewalInterval = TimeSpan.FromMinutes(3);

        // Act
        var duration = options.LeaseDuration;

        // Assert
        duration.Should().Be(TimeSpan.FromSeconds(200));
        options.Validate();
    }

    [Fact]
    public void Should_ignore_a_disabled_heartbeat_in_the_calculation()
    {
        // Arrange
        var options = TestData.Options();

        options.Advanced.EnableLeaseRenewal = false;
        options.Advanced.LeaseRenewalInterval = TimeSpan.FromDays(1);

        // Act
        var duration = options.LeaseDuration;

        // Assert
        duration.Should().Be(TimeSpan.FromMinutes(2));
        options.Validate();
    }

    [Fact]
    public void Should_preserve_explicit_leases_and_restore_calculation_when_the_override_is_removed()
    {
        // Arrange
        var options = TestData.Options();

        options.LeaseDuration = TimeSpan.FromMinutes(1);

        // Act
        var explicitDuration = options.LeaseDuration;

        options.Advanced.LeaseDuration = null;

        // Assert
        explicitDuration.Should().Be(TimeSpan.FromMinutes(1));
        options.LeaseDuration.Should().Be(TimeSpan.FromMinutes(2));
    }

    [Fact]
    public void Should_reject_an_explicit_lease_that_cannot_fit_execution_without_renewal()
    {
        // Arrange
        var options = TestData.Options();

        options.Advanced.EnableLeaseRenewal = false;
        options.Advanced.LeaseDuration = TimeSpan.FromSeconds(35);

        // Act
        var act = options.Validate;

        // Assert
        act.Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public void Should_reject_budgets_that_cannot_be_represented()
    {
        // Arrange
        var options = TestData.Options();

        options.PublishTimeout = TimeSpan.MaxValue;

        // Act
        var act = options.Validate;

        // Assert
        act.Should().Throw<InvalidOperationException>().WithMessage("*supported lease duration*");
    }
}
