namespace MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore.Models;

public sealed class Customer
{
    public Guid Id { get; set; }

    public string Name { get; set; } = "";
}
