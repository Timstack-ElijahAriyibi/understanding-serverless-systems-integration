using System.Text.Json;

namespace BrightHome.Orders;

/// <summary>An HTTP-style reply, independent of API Gateway, so the logic can be checked anywhere.</summary>
public sealed record ApiReply(int StatusCode, string Body, IReadOnlyDictionary<string, string>? Headers = null);

/// <summary>
/// Chapter 3's deliberately limited design: check the order and say honestly
/// what happened. Nothing is saved, so the reply never says "received" or "saved".
/// </summary>
public static class ValidationService
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    public static ApiReply Check(string? body, string? callerCustomerId)
    {
        var outcome = OrderValidator.Validate(body, callerCustomerId);
        if (!outcome.IsValid)
            return Reply(outcome.StatusCode, new { error = outcome.Error });

        var priced = Pricing.Price(outcome.Request!);
        return Reply(200, new { result = "Validation passed", total = Pricing.Format(priced.Total) });
    }

    private static ApiReply Reply(int status, object body) =>
        new(status, JsonSerializer.Serialize(body, Json),
            new Dictionary<string, string> { ["content-type"] = "application/json" });
}
