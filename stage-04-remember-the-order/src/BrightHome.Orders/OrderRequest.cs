namespace BrightHome.Orders;

/// <summary>One line of an order: a product code and a number of individual units.</summary>
public sealed record OrderLine(string ProductCode, int Quantity);

/// <summary>Where the parcel should go. Only US addresses are accepted at present.</summary>
public sealed record DeliveryAddress(string Line1, string City, string State, string ZipCode, string Country);

/// <summary>
/// An order request after it has passed every check in <see cref="OrderValidator"/>.
/// Notice what is missing: there is no price. BrightHome calculates that itself.
/// </summary>
public sealed record OrderRequest(
    string SubmissionKey,
    string CustomerId,
    IReadOnlyList<OrderLine> Items,
    DeliveryAddress DeliveryAddress,
    string PaymentAuthorization,
    string Currency);

/// <summary>The amounts BrightHome has worked out from its own catalog.</summary>
public sealed record PricedOrder(OrderRequest Request, IReadOnlyList<PricedLine> Lines, decimal SalesTax, decimal DeliveryCharge, decimal Total);

public sealed record PricedLine(string ProductCode, int Quantity, decimal UnitPrice);

public static class Pricing
{
    public static PricedOrder Price(OrderRequest request)
    {
        var lines = request.Items
            .Select(i => new PricedLine(i.ProductCode, i.Quantity, Catalog.Find(i.ProductCode)!.UnitPrice))
            .ToList();
        decimal goods = lines.Sum(l => l.UnitPrice * l.Quantity);
        decimal tax = lines.Sum(l => Math.Round(l.UnitPrice * l.Quantity * Catalog.SalesTaxRate, 2, MidpointRounding.AwayFromZero));
        return new PricedOrder(request, lines, tax, Catalog.DeliveryCharge, goods + tax + Catalog.DeliveryCharge);
    }

    /// <summary>Money is shown and stored with exactly two decimal places, e.g. "31.22".</summary>
    public static string Format(decimal amount) =>
        amount.ToString("0.00", System.Globalization.CultureInfo.InvariantCulture);
}
