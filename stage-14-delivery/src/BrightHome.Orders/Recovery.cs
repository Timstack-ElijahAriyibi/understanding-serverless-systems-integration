using System.Text.Json;

namespace BrightHome.Orders;

// ---------------------------------------------------------------- orders left behind (Chapter 9 and 12)

/// <summary>Orders that are still Received, found through a small index that holds only those orders.</summary>
public interface IReceivedOrders
{
    /// <summary>Orders still Received whose creation time is at or before <paramref name="cutoff"/>.</summary>
    Task<IReadOnlyList<string>> StillReceivedSinceAsync(DateTimeOffset cutoff, CancellationToken ct);
}

/// <summary>
/// Every five minutes: is any order still Received ten minutes after it arrived? Normally an
/// order leaves Received within seconds. For each one found, look at its workflow: none at
/// all means its news never reached the coordinator; a failed one means the workflow stopped
/// before recording anything. Either way, raise OrderStranded for a person. A running
/// execution is only slow, and is left alone. This check does not depend on any message
/// arriving, which is why it complements the coordinator's own alert.
/// </summary>
public sealed class StrandedOrderCheck(IReceivedOrders received, IWorkflowStarter workflows, IAlerts alerts, TimeProvider clock)
{
    public static readonly TimeSpan Threshold = TimeSpan.FromMinutes(10);

    public async Task<IReadOnlyList<string>> RunAsync(CancellationToken ct = default)
    {
        var stranded = new List<string>();
        foreach (var orderId in await received.StillReceivedSinceAsync(clock.GetUtcNow() - Threshold, ct))
        {
            var status = await workflows.GetStatusAsync(OrderCoordinator.ExecutionName(orderId), ct);
            if (status is "RUNNING" or "PENDING_REDRIVE") continue;
            alerts.Raise("OrderStranded", orderId, status is null
                ? "still Received after 10 minutes, and no workflow was ever started"
                : $"still Received after 10 minutes; order-{orderId} is {status}");
            stranded.Add(orderId);
        }
        return stranded;
    }
}

// ---------------------------------------------------------------- reconciliation (Chapter 13)

/// <summary>One reservation as the warehouse sees it.</summary>
/// Shipped means the warehouse has accepted it for shipment; ShipmentReference is the
/// shipment request's key, such as BH1042-SHIP-1, when the warehouse reports one.
public sealed record WarehouseReservation(string ExternalReference, string ReservationId, DateTimeOffset ExpiresAt, bool Shipped, bool Released,
    string? ShipmentReference = null);

/// <summary>The warehouse's own list of reservations: in the simulator, its table; in reality, its report or API.</summary>
public interface IReservationLedger
{
    Task<IReadOnlyList<WarehouseReservation>> ListAsync(CancellationToken ct);
}

/// <summary>
/// "Reservations to orders", every hour (Chapter 13). Compares what the warehouse holds, or
/// has handed over for shipment, with what BrightHome's orders say. Each difference is a
/// question for Operations, not an automatic fix: the evidence decides what happened.
///  - A reservation still held must belong to an order that still needs stock.
///  - A reservation handed over for shipment must belong to an order whose shipment has been
///    requested. If the warehouse's dispatch notice for it was recorded more than 15 minutes
///    ago, the order must show Shipped or Delivered: otherwise the parcel left, but the order
///    never recorded it (for example, a notice recorded but never applied to the workflow).
/// </summary>
public sealed class ReservationReconciliation(IReservationLedger warehouse, IOrderStore orders, IWorkflowRecords records, IAlerts alerts, TimeProvider clock)
{
    private static readonly HashSet<string> NeedsStock = ["StockReserved", "PaymentOutcomeUnknown", "PaymentConfirmed", "ShipmentRequested", "OnHold"];
    private static readonly HashSet<string> ShipmentUnderway = ["PaymentConfirmed", "ShipmentRequested", "Shipped", "Delivered", "OnHold"];
    public static readonly TimeSpan NoticeGrace = TimeSpan.FromMinutes(15);

    public async Task<IReadOnlyList<string>> RunAsync(CancellationToken ct = default)
    {
        var differences = new List<string>();
        foreach (var r in await warehouse.ListAsync(ct))
        {
            if (r.Released) continue;                                         // returned to sale
            if (!r.Shipped && r.ExpiresAt <= clock.GetUtcNow()) continue;     // lapsed: nothing held any more
            var orderId = r.ExternalReference.Split("-RESERVE-")[0];
            var order = await orders.GetOrderAsync(orderId, ct);
            string? problem;
            if (order is null)
                problem = $"{r.ReservationId} is {(r.Shipped ? "handed over for shipment" : "held")} for {orderId}, which BrightHome does not know";
            else if (r.Shipped)
                problem = await ShipmentProblemAsync(r, order, ct);
            else
                problem = !NeedsStock.Contains(order.Status) ? $"{r.ReservationId} is still held, but {orderId} is {order.Status}"
                    : order.Reservation?.ReservationId != r.ReservationId && order.Status != "Received" ? $"{r.ReservationId} is held, but {orderId} records {order.Reservation?.ReservationId ?? "no reservation"}"
                    : null;
            if (problem is null) continue;
            alerts.Raise("ReconciliationDifference", orderId, problem);
            differences.Add(problem);
        }
        return differences;
    }

    private async Task<string?> ShipmentProblemAsync(WarehouseReservation r, OrderRecord order, CancellationToken ct)
    {
        if (order.Status is "Shipped" or "Delivered") return null;
        if (!ShipmentUnderway.Contains(order.Status))
            return $"{r.ReservationId} was handed over for shipment, but {order.OrderId} is {order.Status}";
        if (r.ShipmentReference is null) return null;
        var notice = await records.GetDispatchNoticeAsync(r.ShipmentReference, ct);
        if (notice is null || clock.GetUtcNow() - notice.ReceivedAt < NoticeGrace) return null; // not left yet, or only just
        return $"{r.ReservationId} left the warehouse as {notice.ShipmentId} at {notice.ReceivedAt:u}, but {order.OrderId} is still {order.Status}";
    }
}

// ---------------------------------------------------------------- redriving a dead-letter queue (Chapter 13)

/// <summary>A dead-letter queue and the queue its messages came from.</summary>
public interface IDeadLetterQueue
{
    /// <summary>Up to <paramref name="max"/> messages, without removing them.</summary>
    Task<IReadOnlyList<(string Handle, string Body)>> PeekAsync(int max, CancellationToken ct);

    /// <summary>Sends the body back to the source queue, then removes it from the dead-letter queue.</summary>
    Task MoveBackAsync(string handle, string body, CancellationToken ct);
}

public sealed record RedriveDecision(string What, string Decision);

/// <summary>
/// Redrive with checks (Chapter 13, "Dead-letter queues"): understand, fix, verify, then
/// reprocess in a controlled batch. This tool does the last two steps for the
/// order-coordinator dead-letter queue. A message goes back only if its order still needs it,
/// that is, the order is still Received. Everything else stays where it is, for a person.
/// The default is a dry run.
/// </summary>
public sealed class CoordinatorRedrive(IDeadLetterQueue dlq, IOrderStore orders)
{
    public async Task<IReadOnlyList<RedriveDecision>> RunAsync(int batchSize, bool dryRun, CancellationToken ct = default)
    {
        var decisions = new List<RedriveDecision>();
        foreach (var (handle, body) in await dlq.PeekAsync(batchSize, ct))
        {
            OrderEventMessage message;
            try { message = OrderEvents.Parse(body); }
            catch (PermanentWorkException ex) { decisions.Add(new("unreadable message", "kept: " + ex.Message)); continue; }

            var order = await orders.GetOrderAsync(message.OrderId, ct);
            var what = $"{message.EventId} {message.EventType} for {message.OrderId}";
            if (message.EventType != "OrderReceived") decisions.Add(new(what, "kept: not an event the coordinator acts on"));
            else if (order is null) decisions.Add(new(what, "kept: the order does not exist"));
            else if (order.Status != "Received") decisions.Add(new(what, $"kept: no longer needed, the order is {order.Status}"));
            else
            {
                if (!dryRun) await dlq.MoveBackAsync(handle, body, ct);
                decisions.Add(new(what, dryRun ? "would move back" : "moved back"));
            }
        }
        return decisions;
    }

    public static string Report(IReadOnlyList<RedriveDecision> decisions) =>
        JsonSerializer.Serialize(decisions, new JsonSerializerOptions(JsonSerializerDefaults.Web));
}
