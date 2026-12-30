namespace BrightHome.Orders;

/// <summary>One line of a reservation request, in the warehouse's own product codes.</summary>
public sealed record WarehouseLine(string Sku, int Units);

/// <summary>
/// What BrightHome sends to the warehouse's reservation API (Chapter 5, "Making the
/// worker safe to repeat"). The external reference, such as BH1042-RESERVE-1, is the
/// stable identity for this intended reservation.
/// </summary>
public sealed record ReservationRequest(string ExternalReference, IReadOnlyList<WarehouseLine> Lines, int HoldMinutes);

public enum ReservationOutcome { Reserved, Unavailable }

/// <summary>The warehouse's answer. AlreadyExisted is true when the reference had been used before.</summary>
public sealed record ReservationResult(ReservationOutcome Outcome, string? ReservationId, DateTimeOffset? ExpiresAt, bool AlreadyExisted);

/// <summary>
/// The warehouse's reservation contract, as its supplier describes it: a second request
/// with the same external reference returns the existing reservation instead of
/// reserving more stock. In this project the warehouse is simulated; a real adapter
/// would call the supplier's API behind this same interface.
/// </summary>
public interface IWarehouse
{
    /// <exception cref="WarehouseUnavailableException">The warehouse could not be reached; trying again later may work.</exception>
    Task<ReservationResult> ReserveAsync(ReservationRequest request, CancellationToken ct);

    /// <summary>
    /// Asks the warehouse to pack and send the stock held by a reservation. The warehouse
    /// enforces its own rules: an expired reservation is refused (Chapter 9).
    /// </summary>
    Task<ShipmentAcceptance> RequestShipmentAsync(ShipmentRequest request, CancellationToken ct);

    /// <summary>Returns reserved stock to sale (compensation when payment is declined).</summary>
    Task ReleaseAsync(string externalReference, string reservationId, CancellationToken ct);
}

/// <summary>An instruction to ship, with its own external reference such as BH1042-SHIP-1.</summary>
public sealed record ShipmentRequest(string ExternalReference, string ReservationId, string OrderId);

public enum ShipmentOutcome { Accepted, ReservationExpired }

public sealed record ShipmentAcceptance(ShipmentOutcome Outcome);

/// <summary>A temporary failure: the warehouse did not answer.</summary>
public sealed class WarehouseUnavailableException(string message) : Exception(message);

/// <summary>
/// BrightHome's product codes and the warehouse's. TEACHING STAND-IN: in this stage
/// the correspondence is fixed in code. Chapter 10's stage replaces it with a product
/// map that the buying team owns.
/// </summary>
public static class ProductCodes
{
    private static readonly Dictionary<string, string> ToWarehouse = new(StringComparer.Ordinal)
    {
        ["LAMP01"] = "WH778",
        ["LAMP03"] = "WH780",
    };

    public static string? WarehouseSku(string productCode) => ToWarehouse.GetValueOrDefault(productCode);
}
