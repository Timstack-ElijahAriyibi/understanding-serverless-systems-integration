namespace BrightHome.Orders;

/// <summary>A product BrightHome sells. Prices are in US dollars, before sales tax.</summary>
public sealed record Product(string Code, string Name, decimal UnitPrice, bool OnSale);

/// <summary>
/// BrightHome's trusted price list. In a real shop this would be read from the
/// catalog application; here it is fixed in code so the example stays small.
/// The browser never decides prices: Chapter 2, "What Mara's order looks like as data".
/// </summary>
public static class Catalog
{
    public const decimal DeliveryCharge = 5.00m;

    /// <summary>
    /// BrightHome's fictional sales tax: 7% on goods, none on delivery, worked out per line
    /// and rounded half up to the cent (Chapter 10). Real US sales tax depends on the state
    /// and locality; this rate exists only for the examples.
    /// </summary>
    public const decimal SalesTaxRate = 0.07m;

    private static readonly Dictionary<string, Product> Products = new(StringComparer.Ordinal)
    {
        ["LAMP01"] = new("LAMP01", "White desk lamp", 24.50m, OnSale: true),
        ["LAMP00"] = new("LAMP00", "Brass desk lamp (discontinued)", 39.00m, OnSale: false),
        // On sale, but the simulated warehouse holds none: used to show StockUnavailable.
        ["LAMP03"] = new("LAMP03", "Green desk lamp", 26.00m, OnSale: true),
    };

    public static Product? Find(string code) => Products.GetValueOrDefault(code);
}
