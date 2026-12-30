using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace BrightHome.Orders;

/// <summary>
/// A short code calculated from the meaningful contents of an order request
/// (Chapter 4, "Let the database decide"). Two requests for the same purchase
/// produce the same fingerprint; any meaningful change produces a different one.
/// </summary>
public static class RequestFingerprint
{
    /// <summary>
    /// BrightHome's normalization rules, which belong in the order contract:
    /// items are compared in product-code order; text in the address is trimmed,
    /// has repeated spaces collapsed and is compared in capitals; ZIP codes are
    /// compared as digits only. So "43215-1204" and "432151204" match.
    /// </summary>
    public static string Calculate(OrderRequest r)
    {
        using var stream = new MemoryStream();
        using (var w = new Utf8JsonWriter(stream))
        {
            // Fields are always written in this fixed order, so the same purchase
            // always produces exactly the same text before it is hashed.
            w.WriteStartObject();
            w.WriteString("customerId", r.CustomerId);
            w.WriteStartArray("items");
            foreach (var item in r.Items.OrderBy(i => i.ProductCode, StringComparer.Ordinal))
            {
                w.WriteStartObject();
                w.WriteString("productCode", item.ProductCode);
                w.WriteNumber("quantity", item.Quantity);
                w.WriteEndObject();
            }
            w.WriteEndArray();
            w.WriteString("line1", Text(r.DeliveryAddress.Line1));
            w.WriteString("city", Text(r.DeliveryAddress.City));
            w.WriteString("state", r.DeliveryAddress.State.ToUpperInvariant());
            w.WriteString("zipCode", new string(r.DeliveryAddress.ZipCode.Where(char.IsAsciiDigit).ToArray()));
            w.WriteString("country", r.DeliveryAddress.Country.ToUpperInvariant());
            w.WriteString("paymentAuthorization", r.PaymentAuthorization);
            w.WriteString("currency", r.Currency);
            w.WriteEndObject();
        }
        return Convert.ToHexStringLower(SHA256.HashData(stream.ToArray()));
    }

    private static string Text(string s) =>
        string.Join(' ', s.Split(' ', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
              .ToUpperInvariant();
}
