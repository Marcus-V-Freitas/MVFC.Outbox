using Microsoft.Extensions.Logging;

namespace MVFC.Outbox.Diagnostics;

internal static partial class OutboxLog
{
    [LoggerMessage(EventId = 1005, Level = LogLevel.Error, Message = "Outbox failure classifier failed for message {MessageId}. The original execution failure remains retryable.")]
    internal static partial void FailureClassificationFailed(this ILogger logger, Guid messageId, Exception exception);

    [LoggerMessage(EventId = 1004, Level = LogLevel.Error, Message = "Outbox message {MessageId} finished, but disposing its execution scope failed. The execution result is preserved.")]
    internal static partial void ScopeDisposalFailed(this ILogger logger, Guid messageId, Exception exception);

    [LoggerMessage(EventId = 1001, Level = LogLevel.Warning, Message = "Outbox message {MessageId} for destination ID {TopicId} failed execution.")]
    internal static partial void PublicationFailed(this ILogger logger, Guid messageId, Guid topicId, Exception exception);

    [LoggerMessage(EventId = 1002, Level = LogLevel.Error, Message = "The Outbox processing cycle failed; the next cycle will retry.")]
    internal static partial void CycleFailed(this ILogger logger, Exception exception);

    [LoggerMessage(EventId = 1003, Level = LogLevel.Error, Message = "Outbox message {MessageId} could not confirm its result. Delivery may be duplicated after lease recovery.")]
    internal static partial void ConfirmationFailed(this ILogger logger, Guid messageId, Exception exception);
}
