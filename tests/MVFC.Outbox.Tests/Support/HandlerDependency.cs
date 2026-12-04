namespace MVFC.Outbox.Tests.Support;

public sealed class HandlerDependency(HandlerProbe probe) : IDisposable
{
    private readonly HandlerProbe _probe = probe;

    public Guid Id { get; } = Guid.NewGuid();

    public void Dispose()
    {
        _probe.DisposedScopes.Add(Id);

        if (_probe.ThrowOnDispose)
            throw new IOException("scope disposal failed");
    }
}
