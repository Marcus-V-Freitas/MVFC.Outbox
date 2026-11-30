using MVFC.Outbox.Aggregates;
using FluentAssertions;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class AggregateRegistryTests
{
    [Fact]
    public void Should_convert_numeric_identities_invariantly_and_allow_null_to_be_validated_by_the_publisher()
    {
        // Arrange
        AggregateRegistry registry = new();
        registry.Map<decimal, decimal>(x => x, "amount");
        registry.Map<string, string?>(_ => null, "text");
        registry.Map<int, NullIdentity>(_ => new(), "invalid");

        // Act
        var numeric = registry.Get(typeof(decimal)).GetId(12.5m);
        var empty = registry.Get(typeof(string)).GetId("ignored");

        // Assert
        numeric.Should().Be("12.5");
        empty.Should().BeEmpty();
        registry.Get(typeof(int)).GetId(1).Should().BeEmpty();
    }

    [Fact]
    public void Should_reject_duplicate_or_unknown_mappings()
    {
        // Arrange
        AggregateRegistry registry = new();
        registry.Map<int, int>(x => x, "number");

        // Act
        var duplicate = () => registry.Map<int, int>(x => x, "other");
        var unknown = () => registry.Get(typeof(string));

        // Assert
        duplicate.Should().Throw<InvalidOperationException>();
        unknown.Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public void Should_validate_mapping_arguments()
    {
        // Arrange
        AggregateRegistry registry = new();

        // Act
        var nullSelector = () => registry.Map<int, int>(null!, "number");
        var emptyAlias = () => registry.Map<int, int>(x => x, "");
        var longAlias = () => registry.Map<int, int>(x => x, new string('x', 129));

        // Assert
        nullSelector.Should().Throw<ArgumentNullException>();
        emptyAlias.Should().Throw<ArgumentException>();
        longAlias.Should().Throw<ArgumentOutOfRangeException>();
    }

    private sealed class NullIdentity
    {
        public override string? ToString() => null;
    }
}
