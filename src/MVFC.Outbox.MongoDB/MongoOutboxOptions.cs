namespace MVFC.Outbox.MongoDB;

public sealed class MongoOutboxOptions
{
    public string ConnectionString { get; set; } = "mongodb://localhost:27017";

    public string DatabaseName { get; set; } = "outbox";

    public string CollectionName { get; set; } = "outbox";

    public void Validate()
    {
        if (string.IsNullOrWhiteSpace(ConnectionString) || string.IsNullOrWhiteSpace(DatabaseName) ||
            string.IsNullOrWhiteSpace(CollectionName))
        {
            throw new InvalidOperationException("Configure a MongoDB connection string, database and collection.");
        }
    }
}
