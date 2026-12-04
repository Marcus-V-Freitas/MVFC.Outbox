using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using MVFC.Outbox.Messages;
using MVFC.Outbox.MySql;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.PostgreSql;
using MVFC.Outbox.Tests.Support;
using Xunit;

namespace MVFC.Outbox.Tests.Integration;

[Collection("Infrastructure")]
public sealed class RelationalMappingTests(InfrastructureFixture fixture)
{
    private readonly InfrastructureFixture _fixture = fixture;

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    public async Task Claim_should_preserve_custom_value_converters(ProviderKind kind)
    {
        // Arrange
        var options = new DbContextOptionsBuilder<ConvertedRelationalOutboxContext>();

        if (kind == ProviderKind.PostgreSql)
        {
            options.UseNpgsql(_fixture.PostgreSql.GetConnectionString());
        }
        else
        {
            options.UseMySQL(_fixture.MySql.GetConnectionString());
        }

        await using var context = new ConvertedRelationalOutboxContext(options.Options);

        var token = TestContext.Current.CancellationToken;

        await context.Database.EnsureDeletedAsync(token);
        await context.Database.EnsureCreatedAsync(token);

        IOutboxExecutionPersistence persistence = kind == ProviderKind.PostgreSql
            ? new PostgreSqlOutboxPersistence<ConvertedRelationalOutboxContext>(context)
            : new MySqlOutboxPersistence<ConvertedRelationalOutboxContext>(context);

        var message = TestData.Message();

        await persistence.StageAsync([message], token);
        await context.SaveChangesAsync(token);
        context.ChangeTracker.Clear();

        var now = FixedTimeProvider.Initial.UtcDateTime;

        // Act
        var claimed = (await persistence.ClaimAsync(now, TimeSpan.FromMinutes(2), 1, false, token)).Single();

        var completed = await persistence.CompleteAsync(claimed.Id, claimed.LeaseToken!.Value, now, now.AddDays(7), token);

        var stored = await persistence.ReadExecutionAsync(message.Id, token);

        // Assert
        completed.Should().BeTrue();
        stored!.AggregateType.Should().Be(message.AggregateType);
        stored.Version.Should().Be(2);
    }

    [Theory]
    [InlineData(ProviderKind.PostgreSql)]
    [InlineData(ProviderKind.MySql)]
    public async Task Atomic_claim_should_use_the_application_table_schema_and_column_names(ProviderKind kind)
    {
        // Arrange
        var options = new DbContextOptionsBuilder<MappedRelationalOutboxContext>();

        if (kind == ProviderKind.PostgreSql)
        {
            options.UseNpgsql(_fixture.PostgreSql.GetConnectionString());
        }
        else
        {
            options.UseMySQL(_fixture.MySql.GetConnectionString(), mysql => mysql.EnableRetryOnFailure());
        }

        await using var context = new MappedRelationalOutboxContext(options.Options);

        var token = TestContext.Current.CancellationToken;

        await context.Database.EnsureDeletedAsync(token);
        await context.Database.EnsureCreatedAsync(token);

        IOutboxExecutionPersistence persistence = kind == ProviderKind.PostgreSql
            ? new PostgreSqlOutboxPersistence<MappedRelationalOutboxContext>(context)
            : new MySqlOutboxPersistence<MappedRelationalOutboxContext>(context);

        var message = TestData.Message();

        await persistence.StageAsync([message], token);
        await context.SaveChangesAsync(token);

        var now = FixedTimeProvider.Initial.UtcDateTime;

        // Act
        var claimed = (await persistence.ClaimAsync(now, TimeSpan.FromMinutes(2), 1, false, token)).Single();

        var failed = await persistence.FailAsync(claimed.Id, claimed.LeaseToken!.Value, now, now, "test", false, token);

        var requeued = await persistence.RequeueAsync(claimed.Id, now, token);

        var recovered = (await persistence.ClaimAsync(now, TimeSpan.FromMinutes(2), 1, false, token)).Single();

        var completed = await persistence.CompleteAsync(recovered.Id, recovered.LeaseToken!.Value, now, now.AddDays(7), token);

        var stored = await persistence.ReadExecutionAsync(message.Id, token);

        // Assert
        failed.Should().BeTrue();
        requeued.Should().BeTrue();
        completed.Should().BeTrue();
        recovered.LeaseToken.Should().NotBe(claimed.LeaseToken.Value);
        stored!.Status.Should().Be(OutboxStatus.Processed);
        stored.Version.Should().Be(5);
    }
}
