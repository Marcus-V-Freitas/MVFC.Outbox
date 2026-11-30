using Wolverine;
using Wolverine.Transports.Sending;

namespace MVFC.Outbox.Wolverine;

/// <summary>Optional transport-specific confirmed send for a prepared Wolverine envelope.</summary>
public interface IWolverineOutboxSender
{
    ValueTask SendAsync(Envelope envelope, ISender defaultSender, string? projectId, CancellationToken cancellationToken);
}
