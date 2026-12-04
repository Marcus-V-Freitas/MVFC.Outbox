using Google.Cloud.PubSub.V1;
using MVFC.Outbox.Wolverine;
using Wolverine;
using Wolverine.Pubsub;
using Wolverine.Pubsub.Internal;
using Wolverine.Runtime;
using Wolverine.Transports.Sending;

namespace MVFC.Outbox.GcpPubSub;

/// <summary>Uses Wolverine's inline sender with an optional project-scoped client set.</summary>
public sealed class GcpPubSubOutboxSender(IWolverineRuntime runtime, GcpPubSubOutboxOptions options)
    : IWolverineOutboxSender
{
    private readonly IWolverineRuntime _runtime = runtime;

    private readonly GcpPubSubOutboxOptions _options = options;

    private readonly Lock _clientLock = new Lock();

    private Task<PublisherServiceApiClient>? clientTask;

    public async ValueTask SendAsync(Envelope envelope, ISender defaultSender, string? projectId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentNullException.ThrowIfNull(defaultSender);
        cancellationToken.ThrowIfCancellationRequested();

        if (projectId is null)
        {
            await defaultSender.SendAsync(envelope).ConfigureAwait(false);

            return;
        }

        var destination = defaultSender.Destination;

        if (_runtime.Endpoints.EndpointFor(destination) is not PubsubEndpoint endpoint)
            throw new InvalidOperationException("The destination must be a configured Pub/Sub endpoint.");

        var clients = new PubsubClientSet()
        {
            ProjectId = projectId,
            EmulatorDetection = _options.EmulatorDetection,
            PublisherApiClient = await GetClientAsync(cancellationToken).ConfigureAwait(false),
        };

        var sender = new InlinePubsubSender(endpoint, _runtime, clients);

        cancellationToken.ThrowIfCancellationRequested();
        await sender.SendAsync(envelope).ConfigureAwait(false);
    }

    private async Task<PublisherServiceApiClient> GetClientAsync(CancellationToken cancellationToken)
    {
        Task<PublisherServiceApiClient> pending;

        lock (_clientLock)
        {
            if (clientTask?.IsFaulted != false)
            {
                clientTask = new PublisherServiceApiClientBuilder
                {
                    EmulatorDetection = _options.EmulatorDetection,
                }.BuildAsync(CancellationToken.None);
            }

            pending = clientTask;
        }

        return await pending.WaitAsync(cancellationToken).ConfigureAwait(false);
    }
}
