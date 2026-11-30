using Xunit;

namespace MVFC.Outbox.Tests.Integration;

[CollectionDefinition("Infrastructure")]
public sealed class InfrastructureCollections : ICollectionFixture<InfrastructureFixture>;
