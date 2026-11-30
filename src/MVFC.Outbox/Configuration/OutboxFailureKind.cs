namespace MVFC.Outbox.Configuration;

/// <summary>Application classification of an execution exception. Uncertain outcomes can already have produced external effects.</summary>
public enum OutboxFailureKind
{
    Transient = 0,
    Permanent = 1,
    Uncertain = 2,
}
