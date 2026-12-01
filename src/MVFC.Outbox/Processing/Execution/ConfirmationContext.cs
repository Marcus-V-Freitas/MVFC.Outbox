namespace MVFC.Outbox.Processing.Execution;

internal sealed record ConfirmationContext(OutboxProcessingResult Result, DateTime NextAttemptAtUtc, bool Terminal);
