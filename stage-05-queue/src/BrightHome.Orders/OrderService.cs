using System.Text.Json;
using System.Text.RegularExpressions;

namespace BrightHome.Orders;

/// <summary>An HTTP-style reply, independent of API Gateway, so the logic can be checked anywhere.</summary>
public sealed record ApiReply(int StatusCode, string Body, IReadOnlyDictionary<string, string>? Headers = null);

/// <summary>
/// POST /orders and GET /orders/{orderId}. The Lambda functions in
/// BrightHome.OrderFunctions are thin wrappers around this class.
///
/// LEARNING STAGE (Chapter 5): after saving an order, ReceiveAsync sends a message to
/// the reserve-stock queue as a separate step. That leaves a gap, which Chapter 6
/// shows and Stage 6 closes with an outbox.
/// </summary>
public sealed partial class OrderService(IOrderStore store, IWorkQueue queue, TimeProvider clock)
{
    /// <summary>The order counter starts at 1, so the first order is BH1042.</summary>
    public const long FirstOrderNumber = 1042;

    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    [GeneratedRegex("^BH[0-9]{1,12}$")]
    private static partial Regex OrderIdPattern();

    /// <summary>POST /orders: accept an order once per submission key.</summary>
    /// <param name="statusUrlBase">For example "https://abc123.execute-api.us-east-2.amazonaws.com/orders/".</param>
    public async Task<ApiReply> ReceiveAsync(string? body, string? callerCustomerId, string statusUrlBase, CancellationToken ct = default)
    {
        var validation = OrderValidator.Validate(body, callerCustomerId);
        if (!validation.IsValid)
            return Error(validation.StatusCode, validation.Error!);

        var request = validation.Request!;
        var priced = Pricing.Price(request);
        var fingerprint = RequestFingerprint.Calculate(request);

        try
        {
            // Take the next number. If this request turns out to be a repeat, the
            // number is simply never used: a gap is harmless, a duplicate is not.
            long counter = await store.NextOrderNumberAsync(ct);
            string orderId = "BH" + (FirstOrderNumber - 1 + counter);

            var now = clock.GetUtcNow();
            var submission = new SubmissionRecord(request.SubmissionKey, orderId, fingerprint, now);
            var order = new OrderRecord(
                orderId, request.CustomerId, request.SubmissionKey, priced.Lines, priced.SalesTax, priced.DeliveryCharge,
                priced.Total, request.Currency, request.DeliveryAddress, request.PaymentAuthorization,
                Status: "Received", CreatedAt: now, UpdatedAt: now, Revision: 1);

            var result = await store.TryCreateAsync(submission, order, ct);
            if (result == CreateResult.Created)
            {
                // Step two of two. If this fails, the order is saved but nobody is told
                // about it, and a retry will not help: the retry is recognized as a
                // repeat and returns the original answer. This is the dual write
                // problem from Chapter 6, left in place here on purpose.
                try
                {
                    await queue.SendReserveStockAsync(ReserveStockMessage.For(orderId, now), ct);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    return Error(503, "the order was recorded but could not be passed on for processing; please try again with the same submissionKey");
                }
                return Accepted(orderId, order.Status, statusUrlBase);
            }

            // The submission key has been used before. Is this the same purchase?
            var existing = await store.GetSubmissionAsync(request.SubmissionKey, ct);
            if (existing is null)
                return Error(503, "the order could not be confirmed; please try again with the same submissionKey");

            if (existing.RequestFingerprint != fingerprint)
                return Error(409, "This submission key has already been used for a different order.");

            // Same purchase: give back the original answer, with the order's current status.
            var original = await store.GetOrderAsync(existing.OrderId, ct);
            return Accepted(existing.OrderId, original?.Status ?? "Received", statusUrlBase);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // We do not know whether the order was saved. Saying "accepted" would be a
            // promise we cannot keep; saying "failed" might be untrue. 503 tells the
            // caller to retry with the same submission key, which is safe (Chapter 4).
            return Error(503, "the order could not be confirmed; please try again with the same submissionKey");
        }
    }

    /// <summary>GET /orders/{orderId}: report the recorded status to the customer who owns the order.</summary>
    public async Task<ApiReply> GetStatusAsync(string? orderId, string? callerCustomerId, CancellationToken ct = default)
    {
        if (string.IsNullOrEmpty(callerCustomerId))
            return Error(401, "the caller is not identified as a customer");

        // Unknown format, missing order and someone else's order all get the same 404,
        // so the reply never confirms to a stranger that an order exists (Chapter 2).
        if (orderId is null || !OrderIdPattern().IsMatch(orderId))
            return Error(404, "order not found");

        var order = await store.GetOrderAsync(orderId, ct);
        if (order is null || order.CustomerId != callerCustomerId)
            return Error(404, "order not found");

        return Reply(200, new
        {
            orderId = order.OrderId,
            status = order.Status,
            total = Pricing.Format(order.Total),
            currency = order.Currency,
            createdAt = order.CreatedAt,
            updatedAt = order.UpdatedAt,
        });
    }

    private static ApiReply Accepted(string orderId, string status, string statusUrlBase) =>
        Reply(202, new { orderId, status, statusUrl = statusUrlBase + orderId });

    private static ApiReply Error(int status, string message) => Reply(status, new { error = message });

    private static ApiReply Reply(int status, object body) =>
        new(status, JsonSerializer.Serialize(body, Json),
            new Dictionary<string, string> { ["content-type"] = "application/json" });
}
