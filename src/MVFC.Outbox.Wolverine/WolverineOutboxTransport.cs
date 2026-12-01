using MVFC.Outbox.Messages;
using MVFC.Outbox.Transport;
using MVFC.Outbox.Wolverine.Mappings;
using Wolverine.Runtime;
using Wolverine.Transports.Sending;

namespace MVFC.Outbox.Wolverine;

/// <summary>Uses explicitly configured inline endpoints; the Outbox remains the only durable queue.</summary>
public sealed class WolverineOutboxTransport : IOutboxTransport
{
    private readonly IWolverineRuntime _runtime;
    private readonly IOutboxEndpointResolver _endpoints;
    private readonly IWolverineOutboxSender? _sender;

    public WolverineOutboxTransport(IWolverineRuntime runtime, IOutboxEndpointResolver endpoints)
        : this(runtime, endpoints, sender: null)
    {
    }

    public WolverineOutboxTransport(IWolverineRuntime runtime, IOutboxEndpointResolver endpoints, IWolverineOutboxSender? sender)
    {
        _runtime = runtime;
        _endpoints = endpoints;
        _sender = sender;
    }

    public async ValueTask PublishAsync(OutboxMessage message, string topic, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNullOrEmpty(topic);

        cancellationToken.ThrowIfCancellationRequested();

        var destination = _endpoints.Resolve(topic, message.ProjectId);
        var agent = _runtime.Endpoints.GetOrBuildSendingAgent(destination);

        if (agent is not InlineSendingAgent inline)
            throw new InvalidOperationException("Outbox publication requires a confirmed inline sender.");

        var envelope = OutboxEnvelopeMapper.Map(message, destination);

        if (_sender is not null)
            await _sender.SendAsync(envelope, inline.Sender, message.ProjectId, cancellationToken).ConfigureAwait(false);
        else
            await inline.Sender.SendAsync(envelope).ConfigureAwait(false);
    }
}
