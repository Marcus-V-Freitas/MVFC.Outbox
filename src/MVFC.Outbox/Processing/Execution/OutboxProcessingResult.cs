using MVFC.Outbox.Messages;

namespace MVFC.Outbox.Processing.Execution;

internal sealed record OutboxProcessingResult(OutboxMessage Message, string? ErrorCode = null, bool Terminal = false, bool Uncertain = false);
