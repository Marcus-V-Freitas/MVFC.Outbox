using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using MongoDB.EntityFrameworkCore.Extensions;
using MVFC.Outbox.EntityFrameworkCore.Extensions;
using MVFC.Outbox.MongoDB.EntityFrameworkCore.Extensions;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class OutboxModelMappingTests
{
    [Fact]
    public void Should_map_the_default_table_and_allow_an_explicit_table_and_schema()
    {
        // Arrange
        var model = new ModelBuilder();

        // Act
        var entity = model.AddOutboxTable();

        var defaultName = entity.Metadata.GetTableName();

        var custom = model.AddOutboxTable("pending_messages", schema: "integration");

        // Assert
        defaultName.Should().Be("outbox");
        custom.Metadata.GetTableName().Should().Be("pending_messages");
        custom.Metadata.GetSchema().Should().Be("integration");
    }

    [Fact]
    public void Should_map_the_default_collection_and_allow_an_explicit_collection()
    {
        // Arrange
        var model = new ModelBuilder();

        // Act
        var entity = model.AddOutboxCollection();

        var defaultName = entity.Metadata.GetCollectionName();

        var custom = model.AddOutboxCollection("pending_messages");

        // Assert
        defaultName.Should().Be("outbox");
        custom.Metadata.GetCollectionName().Should().Be("pending_messages");
    }
}
