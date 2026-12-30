namespace BrightHome.Orders;

/// <summary>
/// The states from Chapter 1, the moves allowed between them, and the events each move
/// publishes. The workflow's "Record" steps go through these rules, so a mistaken or
/// stale step cannot, for example, move a Shipped order back to StockReserved.
/// </summary>
public static class OrderStates
{
    private static readonly Dictionary<string, string[]> Allowed = new()
    {
        ["Received"] = ["StockReserved", "StockUnavailable", "OnHold"],
        ["StockReserved"] = ["PaymentConfirmed", "PaymentDeclined", "PaymentOutcomeUnknown", "OnHold"],
        ["PaymentOutcomeUnknown"] = ["PaymentConfirmed", "PaymentDeclined", "OnHold"],
        // PaymentConfirmed to PaymentConfirmed: the reservation expired and was renewed (Chapter 9, "Undoing").
        ["PaymentConfirmed"] = ["PaymentConfirmed", "ShipmentRequested", "Cancelled", "OnHold"],
        ["ShipmentRequested"] = ["Shipped", "OnHold"],
        ["Shipped"] = ["Delivered"],
        // A compensation that fails after these outcomes puts the order on hold for a person.
        ["StockUnavailable"] = ["OnHold"],
        ["PaymentDeclined"] = ["OnHold"],
        ["OnHold"] = ["Cancelled"],
    };

    public static bool CanMove(string from, string to) => Allowed.TryGetValue(from, out var next) && next.Contains(to);

    /// <summary>The events a move publishes (Chapter 7's table of BrightHome's news).</summary>
    public static string[] EventsFor(string from, string to) => (from, to) switch
    {
        ("PaymentConfirmed", "PaymentConfirmed") => ["StockReReserved"],
        // Under BrightHome's Finance policy a sale is recorded when the parcel ships,
        // so SaleConfirmed is published at the same moment as OrderShipped (Chapter 7).
        (_, "Shipped") => ["OrderShipped", "SaleConfirmed"],
        (_, "Delivered") => ["OrderDelivered"],
        (_, "OnHold") => ["OrderOnHold"],
        (_, "Cancelled") => ["OrderCancelled"],
        _ => [to],
    };
}
