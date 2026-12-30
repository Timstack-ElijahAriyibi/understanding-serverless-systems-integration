using System.Text.Json;

namespace BrightHome.Orders;

public enum WorkOutcome
{
    /// <summary>The work was done now.</summary>
    Done,
    /// <summary>The work had already been done; nothing more was needed.</summary>
    AlreadyDone,
}

/// <summary>
/// A failure that will happen again however often the message is retried, for example
/// an order that does not exist. The message should go to the dead-letter queue.
/// </summary>
public sealed class PermanentWorkException(string message) : Exception(message);

/// <summary>
/// The ReserveStock worker from Chapter 5. It takes one message, reads the order, and
/// asks the warehouse to reserve stock. It is written to be safe when the same message
/// arrives more than once:
///  1. if the order is no longer Received, the work has been done, so it stops;
///  2. the warehouse request always carries the same external reference, so a repeat
///     after a crash returns the existing reservation instead of reserving more.
/// </summary>
public sealed class ReserveStockWorker(IOrderStore orders, IWarehouse warehouse, TimeProvider clock)
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    public const int HoldMinutes = 30;

    /// <summary>
    /// TEACHING HOOK. Runs after the warehouse has answered and before the order is
    /// updated. The scenarios and the optional fault setting use it to imitate a crash
    /// at the worst moment (Chapter 5's "bad day" timeline). Null in normal use.
    /// </summary>
    public Func<string, Task>? AfterWarehouseAnswered { get; init; }

    public async Task<WorkOutcome> ProcessAsync(string messageBody, CancellationToken ct = default)
    {
        ReserveStockMessage? message;
        try { message = JsonSerializer.Deserialize<ReserveStockMessage>(messageBody, Json); }
        catch (JsonException) { throw new PermanentWorkException("message is not valid JSON"); }
        if (message is null || string.IsNullOrEmpty(message.OrderId))
            throw new PermanentWorkException("message has no orderId");

        var order = await orders.GetOrderAsync(message.OrderId, ct)
            ?? throw new PermanentWorkException($"order {message.OrderId} does not exist");

        // Safe repeat, check 1: has this work already been recorded?
        if (order.Status != "Received")
            return WorkOutcome.AlreadyDone;

        var lines = new List<WarehouseLine>();
        foreach (var item in order.Items)
        {
            var sku = ProductCodes.WarehouseSku(item.ProductCode)
                ?? throw new PermanentWorkException($"no warehouse code for product {item.ProductCode}");
            lines.Add(new WarehouseLine(sku, item.Quantity));
        }

        // Safe repeat, check 2: the same intention always uses the same reference.
        var result = await warehouse.ReserveAsync(
            new ReservationRequest(order.OrderId + "-RESERVE-1", lines, HoldMinutes), ct);

        if (AfterWarehouseAnswered is not null)
            await AfterWarehouseAnswered(order.OrderId);

        var (status, reservation) = result.Outcome == ReservationOutcome.Reserved
            ? ("StockReserved", new ReservationRecord(result.ReservationId!, result.ExpiresAt!.Value))
            : ("StockUnavailable", (ReservationRecord?)null);

        if (await orders.TryUpdateStatusAsync(order.OrderId, order.Revision, status, reservation, clock.GetUtcNow(), ct))
            return WorkOutcome.Done;

        // Someone else changed the order first (perhaps another copy of this message).
        var latest = await orders.GetOrderAsync(order.OrderId, ct);
        return latest is not null && latest.Status != "Received"
            ? WorkOutcome.AlreadyDone
            : throw new InvalidOperationException($"order {order.OrderId} could not be updated");
    }
}
