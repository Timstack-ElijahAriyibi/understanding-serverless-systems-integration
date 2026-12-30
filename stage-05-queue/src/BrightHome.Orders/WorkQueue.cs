namespace BrightHome.Orders;

/// <summary>
/// The reserve-stock queue, seen from the code that puts work on it (the producer).
/// In AWS this is an SQS queue; the scenarios use an in-memory list.
/// </summary>
public interface IWorkQueue
{
    Task SendReserveStockAsync(ReserveStockMessage message, CancellationToken ct);
}

/// <summary>
/// The message on the queue (Chapter 5, "Queues, producers and consumers"). It only
/// points at the order; the Orders table remains the authority on everything else.
/// </summary>
public sealed record ReserveStockMessage(string MessageType, string OrderId, DateTimeOffset RequestedAt)
{
    public static ReserveStockMessage For(string orderId, DateTimeOffset at) => new("ReserveStockRequested", orderId, at);
}
