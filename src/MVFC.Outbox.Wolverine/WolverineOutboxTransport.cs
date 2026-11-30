using System.Text.Json;
using MVFC.Outbox.Messages;
using MVFC.Outbox.Transport;
using System.Text;
using Wolverine;
using Wolverine.Runtime;
using Wolverine.Transports.Sending;

namespace MVFC.Outbox.Wolverine;

/// <summary>Uses explicitly configured inline endpoints; the Outbox remains the only durable queue.</summary>
public sealed class WolverineOutboxTransport : IOutboxTransport
{
    private readonly IWolverineRuntime runtime;
    private readonly IOutboxEndpointResolver endpoints;
    private readonly IWolverineOutboxSender? sender;

    public WolverineOutboxTransport(IWolverineRuntime runtime, IOutboxEndpointResolver endpoints)
        : this(runtime, endpoints, sender: null)
    {
    }

    public WolverineOutboxTransport(IWolverineRuntime runtime, IOutboxEndpointResolver endpoints, IWolverineOutboxSender? sender)
    {
        this.runtime = runtime;
        this.endpoints = endpoints;
        this.sender = sender;
    }

    public async ValueTask PublishAsync(OutboxMessage message, string topic, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNullOrEmpty(topic);

        cancellationToken.ThrowIfCancellationRequested();
        var destination = endpoints.Resolve(topic, message.ProjectId);
        var agent = runtime.Endpoints.GetOrBuildSendingAgent(destination);

        if (agent is not InlineSendingAgent inline)
            throw new InvalidOperationException("Outbox publication requires a confirmed inline sender.");

        Envelope envelope = new()
        {
            Id = message.Id,
            Data = Encoding.UTF8.GetBytes(message.Payload),
            MessageType = message.MessageType,
            ContentType = "application/json",
            Destination = destination,
            DeduplicationId = message.Id.ToString("D"),
            CorrelationId = message.Id.ToString("D"),
        };

        if (message.AttributesJson is not null)
        {
            var attributes = JsonSerializer.Deserialize<Dictionary<string, string>>(message.AttributesJson)
                ?? throw new JsonException("Outbox attributes cannot be null.");
            foreach (var attribute in attributes)
                envelope.Headers[attribute.Key] = attribute.Value;
        }

        envelope.Headers["outbox-message-id"] = message.Id.ToString("D");
        envelope.Headers["outbox-topic-id"] = message.TopicId.ToString("D");
        envelope.Headers["aggregate-id"] = message.AggregateId;
        envelope.Headers["aggregate-type"] = message.AggregateType;
        envelope.Headers["schema-version"] = message.SchemaVersion.ToString(System.Globalization.CultureInfo.InvariantCulture);

        if (sender is not null)
            await sender.SendAsync(envelope, inline.Sender, message.ProjectId, cancellationToken).ConfigureAwait(false);
        else
            await inline.Sender.SendAsync(envelope).AsTask().WaitAsync(cancellationToken).ConfigureAwait(false);
    }
}
