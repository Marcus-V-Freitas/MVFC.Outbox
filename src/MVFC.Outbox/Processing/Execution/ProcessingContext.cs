using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using MVFC.Outbox.Configuration;

namespace MVFC.Outbox.Processing.Execution;

/// <summary>Shares processing dependencies without owning service scopes or message state.</summary>
internal sealed record ProcessingContext(
    OutboxOptions Options,
    TimeProvider Clock,
    RetryDelay RetryDelay,
    ILogger Logger,
    IServiceScopeFactory Scopes);
