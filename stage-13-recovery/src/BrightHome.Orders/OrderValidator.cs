using System.Text.Json;
using System.Text.RegularExpressions;

namespace BrightHome.Orders;

/// <summary>The result of validation: either a usable request, or one clear reason it was refused.</summary>
public sealed record ValidationOutcome(OrderRequest? Request, int StatusCode, string? Error)
{
    public bool IsValid => Request is not null;
    public static ValidationOutcome Ok(OrderRequest r) => new(r, 200, null);
    public static ValidationOutcome Fail(int status, string error) => new(null, status, error);
}

/// <summary>
/// Checks an incoming order body against BrightHome's order contract (Chapter 2)
/// in the order Chapter 3 describes: format, business rules, then authorization.
/// It reports the first problem it finds, so the caller gets one clear message.
/// </summary>
public static partial class OrderValidator
{
    public const int MinQuantity = 1;
    public const int MaxQuantity = 5;

    [GeneratedRegex("^[A-Za-z0-9-]{1,64}$")]
    private static partial Regex SubmissionKeyPattern();

    // A check of the shape of a US ZIP code, "43215" or "43215-1204". It does not
    // prove the ZIP code exists; a real shop would use an address-lookup service.
    [GeneratedRegex("^[0-9]{5}(-?[0-9]{4})?$")]
    private static partial Regex ZipCodePattern();

    [GeneratedRegex("^[A-Za-z]{2}$")]
    private static partial Regex StatePattern();

    /// <param name="body">The request body as text, exactly as it arrived.</param>
    /// <param name="callerCustomerId">
    /// The customer the caller has been identified as, or null if unidentified.
    /// In stages 3 and 4 this comes from a clearly labeled demonstration header;
    /// the Chapter 11 stage replaces it with real sign-in.
    /// </param>
    public static ValidationOutcome Validate(string? body, string? callerCustomerId)
    {
        // 1. Format: can we read the text as a JSON object at all?
        JsonDocument doc;
        try
        {
            doc = JsonDocument.Parse(body ?? "");
        }
        catch (JsonException)
        {
            return ValidationOutcome.Fail(400, "request body is not valid JSON");
        }

        using (doc)
        {
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object)
                return ValidationOutcome.Fail(400, "request body must be a JSON object");

            // 1. Format, continued: required fields with the right types.
            if (!TryString(root, "submissionKey", out var submissionKey))
                return ValidationOutcome.Fail(400, "submissionKey is required");
            if (!SubmissionKeyPattern().IsMatch(submissionKey))
                return ValidationOutcome.Fail(400, "submissionKey must be 1 to 64 letters, digits or hyphens");

            if (!TryString(root, "customerId", out var customerId))
                return ValidationOutcome.Fail(400, "customerId is required");

            if (!root.TryGetProperty("items", out var itemsElement) || itemsElement.ValueKind != JsonValueKind.Array)
                return ValidationOutcome.Fail(400, "items must be a list");
            if (itemsElement.GetArrayLength() == 0)
                return ValidationOutcome.Fail(400, "items must contain at least one product");

            var lines = new List<OrderLine>();
            foreach (var item in itemsElement.EnumerateArray())
            {
                if (item.ValueKind != JsonValueKind.Object || !TryString(item, "productCode", out var code))
                    return ValidationOutcome.Fail(400, "each item needs a productCode");
                if (!item.TryGetProperty("quantity", out var q) || q.ValueKind != JsonValueKind.Number)
                    return ValidationOutcome.Fail(400, "quantity must be a number");
                if (!q.TryGetDecimal(out var qd) || qd != decimal.Truncate(qd) || qd > int.MaxValue || qd < int.MinValue)
                    return ValidationOutcome.Fail(400, "quantity must be a whole number");
                lines.Add(new OrderLine(code, (int)qd));
            }

            if (!root.TryGetProperty("deliveryAddress", out var addr) || addr.ValueKind != JsonValueKind.Object)
                return ValidationOutcome.Fail(400, "deliveryAddress is required");
            if (!TryString(addr, "line1", out var line1)) return ValidationOutcome.Fail(400, "deliveryAddress.line1 is required");
            if (!TryString(addr, "city", out var city)) return ValidationOutcome.Fail(400, "deliveryAddress.city is required");
            if (!TryString(addr, "state", out var state)) return ValidationOutcome.Fail(400, "deliveryAddress.state is required");
            if (!TryString(addr, "zipCode", out var zipCode)) return ValidationOutcome.Fail(400, "deliveryAddress.zipCode is required");
            if (!TryString(addr, "country", out var country)) return ValidationOutcome.Fail(400, "deliveryAddress.country is required");

            if (!TryString(root, "paymentAuthorization", out var paymentAuthorization))
                return ValidationOutcome.Fail(400, "paymentAuthorization is required");
            if (!TryString(root, "currency", out var currency))
                return ValidationOutcome.Fail(400, "currency is required");

            // 2. Business rules.
            var seen = new HashSet<string>(StringComparer.Ordinal);
            foreach (var line in lines)
            {
                var product = Catalog.Find(line.ProductCode);
                if (product is null) return ValidationOutcome.Fail(400, $"product {line.ProductCode} does not exist");
                if (!product.OnSale) return ValidationOutcome.Fail(400, $"product {line.ProductCode} is not on sale");
                if (!seen.Add(line.ProductCode))
                    return ValidationOutcome.Fail(400, $"product {line.ProductCode} appears more than once; combine the quantities");
                if (line.Quantity < MinQuantity) return ValidationOutcome.Fail(400, $"quantity must be at least {MinQuantity}");
                if (line.Quantity > MaxQuantity) return ValidationOutcome.Fail(400, $"quantity must be at most {MaxQuantity}");
            }
            if (currency != "USD")
                return ValidationOutcome.Fail(400, "only USD is supported at present");
            if (!string.Equals(country.Trim(), "US", StringComparison.OrdinalIgnoreCase))
                return ValidationOutcome.Fail(400, "only delivery addresses in the US are supported at present");
            if (!StatePattern().IsMatch(state.Trim()))
                return ValidationOutcome.Fail(400, "deliveryAddress.state must be a two-letter state code");
            if (!ZipCodePattern().IsMatch(zipCode.Trim()))
                return ValidationOutcome.Fail(400, "deliveryAddress.zipCode is not a valid ZIP code");
            // Note: we can only check that paymentAuthorization is present. Whether the
            // provider still holds that approval is checked with the provider later (Chapter 9).

            // 3. Authorization: is the caller identified, and are they this customer?
            if (string.IsNullOrEmpty(callerCustomerId))
                return ValidationOutcome.Fail(401, "the caller is not identified as a customer");
            if (!string.Equals(callerCustomerId, customerId, StringComparison.Ordinal))
                return ValidationOutcome.Fail(403, "customerId does not match the signed-in customer");

            return ValidationOutcome.Ok(new OrderRequest(
                submissionKey, customerId, lines,
                new DeliveryAddress(line1.Trim(), city.Trim(), state.Trim().ToUpperInvariant(), zipCode.Trim(), country.Trim()),
                paymentAuthorization, currency));
        }
    }

    private static bool TryString(JsonElement obj, string name, out string value)
    {
        value = "";
        if (!obj.TryGetProperty(name, out var e) || e.ValueKind != JsonValueKind.String) return false;
        value = e.GetString() ?? "";
        return value.Trim().Length > 0;
    }
}
