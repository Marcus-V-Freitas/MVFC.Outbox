namespace MVFC.Outbox.Playground.MongoDB.EntityFrameworkCore.Models;

public sealed class Order
{
    public Guid Id { get; set; }

    public Guid CustomerId { get; set; }

    public decimal Total { get; set; }

    public bool Processed { get; set; }

    public int ProcessingCount { get; set; }
}
