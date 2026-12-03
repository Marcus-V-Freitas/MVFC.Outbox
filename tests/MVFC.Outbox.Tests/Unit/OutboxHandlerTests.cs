using System.Text.Json;
using FluentAssertions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using MVFC.Outbox.Configuration;
using MVFC.Outbox.EntityFrameworkCore;
using MVFC.Outbox.Extensions;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Persistence;
using MVFC.Outbox.Processing;
using MVFC.Outbox.Publishing;
using MVFC.Outbox.Tests.Support;
using MVFC.Outbox.Transport;
using NSubstitute;
using Xunit;

namespace MVFC.Outbox.Tests.Unit;

public sealed class OutboxHandlerTests
{
    private static readonly Guid _routeId = Guid.Parse("a6d21ecc-9cd9-4486-8174-e7f3cae7acb8");

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    private static readonly int[] _expectation = [1, 2];

    [Fact]
    public async Task Should_park_an_unsupported_handler_schema_without_executing_the_handler()
    {
        // Arrange
        await using var provider = Provider(transport: false);

        var message = HandlerMessage();

        message.SchemaVersion = 2;
        await StageAsync(provider, message);

        await using var worker = provider.CreateAsyncScope();

        // Act
        var result = await worker.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token);

        // Assert
        result.Failed.Should().Be(1);
        provider.GetRequiredService<HandlerProbe>().Calls.Should().BeEmpty();

        var error = (await worker.ServiceProvider.GetRequiredService<IOutboxPersistence>().GetErrorsAsync(1, Token)).Single();

        error.IsTerminal.Should().BeTrue();
        error.LastErrorCode.Should().Be("HandlerSchemaVersionUnsupported");
    }

    [Fact]
    public async Task Should_deliver_optional_publication_metadata_to_the_custom_handler()
    {
        // Arrange
        await using var provider = Provider(transport: false);

        await using (var producer = provider.CreateAsyncScope())
        {
            var publisher = producer.ServiceProvider.GetRequiredService<IOutboxPublisher>();

            await publisher.For(TestData.Order()).ToHandler(_routeId)
                .WithProjectId("another-project")
                .WithAttributes(new Dictionary<string, string> { ["source"] = "checkout" })
                .EnqueueAsync(Token);
            await producer.ServiceProvider.GetRequiredService<OutboxDbContext>().SaveChangesAsync(Token);
        }

        // Act
        await using var worker = provider.CreateAsyncScope();

        var result = await worker.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token);

        // Assert
        result.Processed.Should().Be(1);

        var context = provider.GetRequiredService<HandlerProbe>().Calls.Should().ContainSingle().Subject;

        context.ProjectId.Should().Be("another-project");
        context.Attributes.Should().Contain("source", "checkout");
    }

    [Theory]
    [InlineData("null")]
    [InlineData("{invalid")]
    public async Task Should_keep_corrupted_attribute_snapshots_retryable_without_executing_the_handler(string json)
    {
        // Arrange
        await using var provider = Provider(transport: false);

        var message = HandlerMessage();

        message.AttributesJson = json;
        await StageAsync(provider, message);

        // Act
        await using var worker = provider.CreateAsyncScope();

        var result = await worker.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token);

        // Assert
        result.Failed.Should().Be(1);
        provider.GetRequiredService<HandlerProbe>().Calls.Should().BeEmpty();

        var error = (await worker.ServiceProvider.GetRequiredService<IOutboxPersistence>().GetErrorsAsync(1, Token)).Single();

        error.LastErrorCode.Should().Be(nameof(JsonException));
        error.IsTerminal.Should().BeFalse();
    }

    [Fact]
    public async Task Should_route_handler_and_transport_messages_independently_and_dispose_each_handler_scope()
    {
        // Arrange
        await using var provider = Provider();

        var probe = provider.GetRequiredService<HandlerProbe>();

        var first = TestData.Order();

        var second = new TestOrder(Guid.NewGuid(), "second");

        await using (var producer = provider.CreateAsyncScope())
        {
            var publisher = producer.ServiceProvider.GetRequiredService<IOutboxPublisher>();

            await publisher.ForEach(new[] { first, second }).ToHandler(_routeId).EnqueueAsync(Token);
            await publisher.For(first).ToHandler(_routeId).To(TestData.TopicId).EnqueueAsync(Token);
            await producer.ServiceProvider.GetRequiredService<OutboxDbContext>().SaveChangesAsync(Token);
        }

        // Act
        await using var worker = provider.CreateAsyncScope();

        var result = await worker.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token);

        // Assert
        result.Should().Be(new OutboxDispatchResult(3, 3, 0, 0));
        probe.Calls.Should().HaveCount(2);
        probe.Calls.Should().OnlyContain(x => x.RouteId == _routeId && x.AggregateType == "order" &&
            x.AggregateId == x.Message.Id.ToString() && x.Attempt == 1 && x.MessageId != Guid.Empty);
        probe.Calls.Select(x => x.Message).Should().BeEquivalentTo(new[] { first, second });
        probe.Scopes.Distinct().Should().HaveCount(2);
        probe.DisposedScopes.Should().BeEquivalentTo(probe.Scopes);
        await provider.GetRequiredService<IOutboxTransport>().Received(1).PublishAsync(
            Arg.Is<OutboxMessage>(x => x.DestinationKind == OutboxDestinationKind.Transport),
            "orders-created", Arg.Is<CancellationToken>(x => x.CanBeCanceled));
    }

    [Theory]
    [InlineData("null")]
    [InlineData("invalid json")]
    public async Task Should_keep_invalid_handler_payloads_as_retryable_errors(string payload)
    {
        // Arrange
        await using var provider = Provider(transport: false);

        var message = HandlerMessage();

        message.Payload = payload;
        await StageAsync(provider, message);

        // Act
        await using var worker = provider.CreateAsyncScope();

        var result = await worker.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token);

        // Assert
        result.Failed.Should().Be(1);

        var error = (await worker.ServiceProvider.GetRequiredService<IOutboxPersistence>().GetErrorsAsync(1, Token)).Single();

        error.LastErrorCode.Should().Be(nameof(JsonException));
        error.ExpiresAtUtc.Should().BeNull();
        error.IsTerminal.Should().BeFalse();
        provider.GetRequiredService<HandlerProbe>().Calls.Should().BeEmpty();
    }

    [Fact]
    public async Task Should_retry_a_failed_handler_with_the_same_message_id_and_incremented_attempt()
    {
        // Arrange
        await using var provider = Provider(transport: false);

        var probe = provider.GetRequiredService<HandlerProbe>();

        probe.Behavior = (_, _) => ValueTask.FromException(new IOException("private detail"));

        var message = HandlerMessage();

        await StageAsync(provider, message);

        // Act
        await using (var first = provider.CreateAsyncScope())
        {
            (await first.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token)).Failed.Should().Be(1);

            var error = (await first.ServiceProvider.GetRequiredService<IOutboxPersistence>().GetErrorsAsync(1, Token)).Single();

            provider.GetRequiredService<FixedTimeProvider>().Now = new DateTimeOffset(error.NextAttemptAtUtc);
        }
        probe.Behavior = (_, _) => ValueTask.CompletedTask;

        await using var retry = provider.CreateAsyncScope();

        var result = await retry.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(true, Token);

        // Assert
        result.Published.Should().Be(1);
        probe.Calls.Select(x => x.MessageId).Should().OnlyContain(id => id == message.Id);
        probe.Calls.Select(x => x.Attempt).Should().BeEquivalentTo(_expectation);

        var persisted = await retry.ServiceProvider.GetRequiredService<OutboxDbContext>().Messages.AsNoTracking().SingleAsync(Token);

        persisted.Status.Should().Be(OutboxStatus.Processed);
        persisted.LastErrorCode.Should().BeNull();
    }

    [Theory]
    [InlineData(0, "HandlerMappingMissing")]
    [InlineData(1, "HandlerRouteMappingMissing")]
    [InlineData(2, "HandlerRouteMappingMissing")]
    [InlineData(3, "DestinationKindInvalid")]
    [InlineData(4, "TransportNotConfigured")]
    public async Task Should_park_unroutable_tasks_without_falling_back_to_a_broker(int scenario, string code)
    {
        // Arrange
        await using var provider = Provider(handler: scenario != 0, transport: scenario != 4);

        var message = HandlerMessage();

        if (scenario == 1)
            message.TopicId = Guid.NewGuid();

        if (scenario == 2)
            message.MessageType = "unknown";

        if (scenario == 3)
            message.DestinationKind = (OutboxDestinationKind)99;

        if (scenario == 4)
            message.DestinationKind = OutboxDestinationKind.Transport;

        await StageAsync(provider, message);

        // Act
        await using var worker = provider.CreateAsyncScope();

        var result = await worker.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token);

        // Assert
        result.Failed.Should().Be(1);

        var error = (await worker.ServiceProvider.GetRequiredService<IOutboxPersistence>().GetErrorsAsync(1, Token)).Single();

        error.LastErrorCode.Should().Be(code);
        error.IsTerminal.Should().BeTrue();
        provider.GetRequiredService<HandlerProbe>().Calls.Should().BeEmpty();

        if (scenario != 4)
            await provider.GetRequiredService<IOutboxTransport>().DidNotReceive().PublishAsync(
                Arg.Any<OutboxMessage>(), Arg.Any<string>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Should_preserve_a_handler_lease_when_shutdown_interrupts_execution()
    {
        // Arrange
        await using var provider = Provider(transport: false);

        var probe = provider.GetRequiredService<HandlerProbe>();

        probe.Behavior = (_, token) => new ValueTask(Task.Delay(Timeout.InfiniteTimeSpan, token));
        await StageAsync(provider, HandlerMessage());

        using var stopping = CancellationTokenSource.CreateLinkedTokenSource(Token);

        await using var worker = provider.CreateAsyncScope();

        // Act
        var dispatch = worker.ServiceProvider.GetRequiredService<OutboxDispatcher>()
            .DispatchAsync(cancellationToken: stopping.Token).AsTask();

        await probe.Entered.Task.WaitAsync(Token);
        stopping.Cancel();

        var act = async () => await dispatch;

        // Assert
        await act.Should().ThrowAsync<OperationCanceledException>();

        var message = await worker.ServiceProvider.GetRequiredService<OutboxDbContext>().Messages.AsNoTracking().SingleAsync(Token);

        message.Status.Should().Be(OutboxStatus.Pending);
        message.LeaseToken.Should().NotBeNull();
        probe.DisposedScopes.Should().BeEquivalentTo(probe.Scopes);
    }

    [Fact]
    public void Should_reject_duplicate_handler_registration()
    {
        // Arrange
        var builder = new OutboxBuilder(new ServiceCollection(), TestData.Options(), new Aggregates.AggregateRegistry());

        builder.MapAggregate<TestOrder, Guid>(x => x.Id, "order").Handle<TestOrder, ProbeHandler>();

        // Act
        var act = () => builder.Handle<TestOrder, ProbeHandler>();

        // Assert
        act.Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public async Task Should_apply_the_handler_timeout_and_schedule_a_retry()
    {
        // Arrange
        var clock = new ManualTimeProvider();

        await using var provider = Provider(transport: false, executionClock: clock);

        var options = provider.GetRequiredService<OutboxOptions>();

        options.HandlerTimeout = TimeSpan.FromSeconds(7);
        provider.GetRequiredService<HandlerProbe>().Behavior =
            (_, token) => new ValueTask(Task.Delay(Timeout.InfiniteTimeSpan, token));
        await StageAsync(provider, HandlerMessage());

        await using var worker = provider.CreateAsyncScope();

        // Act
        var dispatch = worker.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token).AsTask();

        var timer = await clock.NextTimerAsync(Token);

        timer.Fire();

        var result = await dispatch;

        // Assert
        result.Failed.Should().Be(1);
        clock.DueTimes.Should().Contain(options.HandlerTimeout);

        var error = (await worker.ServiceProvider.GetRequiredService<IOutboxPersistence>().GetErrorsAsync(1, Token)).Single();

        error.LastErrorCode.Should().Be("ExecutionTimeout");
        error.NextAttemptAtUtc.Should().BeAfter(clock.Now.UtcDateTime);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Should_validate_the_handler_deadline_against_its_lease(bool nonpositive)
    {
        // Arrange
        var options = TestData.Options();

        options.HandlerRoutes.Add(_routeId, "order");
        options.LeaseDuration = TimeSpan.FromMinutes(2);
        options.HandlerTimeout = nonpositive ? TimeSpan.Zero : options.LeaseDuration;
        options.EnableLeaseRenewal = false;

        // Act
        var act = options.Validate;

        // Assert
        act.Should().Throw<InvalidOperationException>();
    }

    /// <summary>Builds a scoped service provider sharing the same in-memory database name across scopes.</summary>
    private static ServiceProvider Provider(bool handler = true, bool transport = true, TimeProvider? executionClock = null)
    {
        var services = new ServiceCollection();

        var clock = new FixedTimeProvider();

        services.AddSingleton(clock);
        services.AddSingleton<TimeProvider>(executionClock ?? clock);
        services.AddSingleton<HandlerProbe>();
        services.AddScoped<HandlerDependency>();

        var name = Guid.NewGuid().ToString();

        services.AddDbContext<OutboxDbContext>(options => options.UseInMemoryDatabase(name));

        if (transport)
            services.AddSingleton(Substitute.For<IOutboxTransport>());

        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Outbox:Topics:" + TestData.TopicId] = "orders-created",
            ["Outbox:HandlerRoutes:" + _routeId] = "order"
        }).Build();

        services.AddOutbox(configuration, builder =>
        {
            builder.ConsumerProducer()
                .MapAggregate<TestOrder, Guid>(x => x.Id, "order")
                .UsePersistence<EntityFrameworkOutboxPersistence<OutboxDbContext>>();

            if (handler)
                builder.Handle<TestOrder, ProbeHandler>();
        });

        return services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
    }

    [Fact]
    public async Task Should_preserve_success_when_the_handler_scope_disposal_fails()
    {
        // Arrange
        await using var provider = Provider(transport: false);

        provider.GetRequiredService<HandlerProbe>().ThrowOnDispose = true;
        await StageAsync(provider, HandlerMessage());

        await using var worker = provider.CreateAsyncScope();

        // Act
        var result = await worker.ServiceProvider.GetRequiredService<OutboxDispatcher>().DispatchAsync(cancellationToken: Token);

        // Assert
        result.Processed.Should().Be(1);
        provider.GetRequiredService<HandlerProbe>().DisposedScopes.Should().ContainSingle();
    }

    private static OutboxMessage HandlerMessage()
    {
        var message = TestData.Message();

        message.DestinationKind = OutboxDestinationKind.Handler;
        message.TopicId = _routeId;
        message.Payload = JsonSerializer.Serialize(TestData.Order(), JsonSerializerOptions.Web);

        return message;
    }

    private static async Task StageAsync(ServiceProvider provider, OutboxMessage message)
    {
        await using var scope = provider.CreateAsyncScope();

        await scope.ServiceProvider.GetRequiredService<IOutboxPersistence>().StageAsync(new[] { message }, Token);
        await scope.ServiceProvider.GetRequiredService<OutboxDbContext>().SaveChangesAsync(Token);
    }
}
