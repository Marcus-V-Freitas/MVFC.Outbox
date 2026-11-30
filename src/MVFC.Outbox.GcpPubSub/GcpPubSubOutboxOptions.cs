using Google.Api.Gax;

namespace MVFC.Outbox.GcpPubSub;

public sealed class GcpPubSubOutboxOptions
{
    public string ProjectId { get; set; } = "";

    public EmulatorDetection EmulatorDetection { get; set; } = EmulatorDetection.EmulatorOrProduction;

    public bool AutoProvision { get; set; }
}
