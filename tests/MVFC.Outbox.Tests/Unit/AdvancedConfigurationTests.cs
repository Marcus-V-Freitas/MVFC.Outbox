using FluentAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Tests.Support;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class AdvancedConfigurationTests
{
    public static TheoryData<string, string, string> Settings => new TheoryData<string, string, string>
    {
        { "BatchSize", "7", "8" },
        { "EnableLeaseRenewal", "false", "true" },
        { "LeaseRenewalInterval", "00:00:20", "00:00:25" },
        { "ClockSkewTolerance", "00:00:01", "00:00:02" },
        { "ConfirmationRetryAttempts", "4", "5" },
        { "ShutdownDrainTimeout", "00:00:25", "00:00:30" },
        { "InfrastructureBackoffMax", "00:00:35", "00:00:40" },
        { "IdlePollMax", "00:00:03", "00:00:04" },
        { "CleanupBatchesPerCycle", "2", "3" },
        { "ConfirmationTimeout", "00:00:12", "00:00:13" },
        { "BacklogSamplingInterval", "00:00:10", "00:00:15" },
        { "MaximumEnqueueBatchSize", "100", "200" },
        { "MaximumPayloadBytes", "1000", "2000" },
        { "FreshBatchesBeforeRetry", "5", "6" },
        { "PollInterval", "00:00:02", "00:00:03" },
        { "LeaseDuration", "00:03:00", "00:04:00" },
        { "CleanupInterval", "00:06:00", "00:07:00" },
        { "CleanupBatchSize", "100", "200" }
    };

    [Theory]
    [MemberData(nameof(Settings))]
    public void Should_bind_legacy_and_nested_values_to_the_same_settings(string name, string value, string _)
    {
        // Arrange
        var flat = Configuration(("Outbox:" + name, value));

        var nested = Configuration(("Outbox:Advanced:" + name, value));

        var duplicate = Configuration(("Outbox:" + name, value), ("Outbox:Advanced:" + name, value));

        // Act
        using var legacy = Register(flat);

        using var advanced = Register(nested);

        using var both = Register(duplicate);

        // Assert
        advanced.GetRequiredService<OutboxOptions>().Advanced.Should()
            .BeEquivalentTo(legacy.GetRequiredService<OutboxOptions>().Advanced);
        advanced.GetRequiredService<OutboxOptions>().Advanced.Should()
            .NotBeEquivalentTo(new OutboxAdvancedOptions());
        both.GetRequiredService<OutboxOptions>().Advanced.Should()
            .BeEquivalentTo(legacy.GetRequiredService<OutboxOptions>().Advanced);
    }

    [Theory]
    [MemberData(nameof(Settings))]
    public void Should_reject_conflicting_flat_and_nested_settings(string name, string value, string different)
    {
        // Arrange
        var configuration = Configuration(("Outbox:" + name, value), ("Outbox:Advanced:" + name, different));

        // Act
        var act = () => Register(configuration);

        // Assert
        act.Should().Throw<InvalidOperationException>().WithMessage("*Conflicting*" + name + "*");
    }

    [Theory]
    [InlineData("Outbox:Advanced:MissingSetting", "1", "*Unknown advanced*")]
    [InlineData("Outbox:Advanced", "invalid", "*must contain named settings*")]
    public void Should_reject_an_invalid_advanced_section(string name, string value, string message)
    {
        // Arrange
        var configuration = Configuration((name, value));

        // Act
        var act = () => Register(configuration);

        // Assert
        act.Should().Throw<InvalidOperationException>().WithMessage(message);
    }

    [Fact]
    public void Should_compare_typed_values_and_keep_builder_precedence()
    {
        // Arrange
        var configuration = Configuration(
            ("Outbox:EnableLeaseRenewal", "True"),
            ("Outbox:Advanced:enableleaserenewal", "true"),
            ("Outbox:Advanced:ConfirmationTimeout", "00:00:12"));

        // Act
        using var provider = Register(configuration, builder =>
        {
            builder.Options.ConfirmationTimeout = TimeSpan.FromSeconds(15);
        });

        var options = provider.GetRequiredService<OutboxOptions>();

        // Assert
        options.EnableLeaseRenewal.Should().BeTrue();
        options.Advanced.ConfirmationTimeout.Should().Be(TimeSpan.FromSeconds(15));
        options.ConfirmationTimeout.Should().Be(TimeSpan.FromSeconds(15));
    }

    [Fact]
    public void Should_validate_nested_limits_before_starting_the_host()
    {
        // Arrange
        var configuration = Configuration(("Outbox:Advanced:MaximumPayloadBytes", "0"));

        // Act
        var act = () => Register(configuration);

        // Assert
        act.Should().Throw<InvalidOperationException>().WithMessage("*limits must be positive*");
    }

    private static IConfiguration Configuration(params (string Key, string Value)[] values)
    {
        var entries = values.ToDictionary(value => value.Key, value => (string?)value.Value);

        entries["Outbox:Topics:" + TestData.TopicId] = "orders-created";

        return new ConfigurationBuilder().AddInMemoryCollection(entries).Build();
    }

    private static ServiceProvider Register(IConfiguration configuration, Action<OutboxBuilder>? configure = null)
    {
        var services = new ServiceCollection();

        services.AddOutbox(configuration, builder =>
        {
            builder.UsePersistence<EntityFrameworkOutboxPersistence<OutboxDbContext>>();
            configure?.Invoke(builder);
        });

        return services.BuildServiceProvider();
    }
}
