using Microsoft.Extensions.Logging;

namespace MVFC.Outbox.Diagnostics;

internal static partial class OutboxLog
{
    [LoggerMessage(EventId = 1001, Level = LogLevel.Warning, Message = "Outbox message {MessageId} for destination ID {TopicId} failed execution.")]
    internal static partial void PublicationFailed(ILogger logger, Guid messageId, Guid topicId, Exception exception);

    [LoggerMessage(EventId = 1002, Level = LogLevel.Error, Message = "The Outbox processing cycle failed; the next cycle will retry.")]
    internal static partial void CycleFailed(ILogger logger, Exception exception);
}
