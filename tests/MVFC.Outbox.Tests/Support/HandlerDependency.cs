namespace MVFC.Outbox.Tests.Support;

public sealed class HandlerDependency(HandlerProbe probe) : IDisposable
{
    public Guid Id { get; } = Guid.NewGuid();

    public void Dispose()
    {
        probe.DisposedScopes.Add(Id);

        if (probe.ThrowOnDispose)
            throw new IOException("scope disposal failed");
    }
}
