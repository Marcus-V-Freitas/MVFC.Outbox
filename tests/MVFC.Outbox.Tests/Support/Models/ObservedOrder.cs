namespace MVFC.Outbox.Tests.Support.Models;

internal sealed record ObservedOrder(Guid Id, int ProcessingCount);
