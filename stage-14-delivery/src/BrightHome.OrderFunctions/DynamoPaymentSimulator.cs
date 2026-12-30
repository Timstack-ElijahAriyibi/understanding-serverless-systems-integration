using System.Globalization;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using BrightHome.Orders;

namespace BrightHome.OrderFunctions;

/// <summary>
/// A SIMULATED payment provider, so the stage can be deployed without a real one. It keeps
/// its records in the PartnerSim table and honors the contract BrightHome confirmed
/// (Chapter 9, "When payment goes quiet"):
///   PAYMENT#CAPTURE#BH1042-PAYMENT-1   the capture made for that key; a repeat returns it
///   PAYMENT#COUNTER                    numbers captures P700, P701, ...
///   PAYMENT#VOID#BH1042-VOID-1, PAYMENT#REFUND#BH1042-REFUND-1
/// Authorizations that start with "PAX" are declined, so the decline path can be tried.
/// With the teaching fault "lose-capture-reply-once", the first capture for each order
/// succeeds but its reply is "lost": the caller sees a timeout.
/// </summary>
public sealed class DynamoPaymentSimulator(IAmazonDynamoDB db, string tableName, string? fault) : IPaymentProvider
{
    public async Task<PaymentResult> CaptureAsync(CaptureRequest request, CancellationToken ct)
    {
        var existing = await LookupAsync(request.IdempotencyKey, ct);
        if (existing.Outcome != PaymentOutcome.NotFound) return existing;

        PaymentResult result;
        if (request.AuthorizationId.StartsWith("PAX", StringComparison.Ordinal))
            result = new PaymentResult(PaymentOutcome.Declined, null);
        else
        {
            var counter = await db.UpdateItemAsync(new UpdateItemRequest
            {
                TableName = tableName,
                Key = new() { ["pk"] = S("PAYMENT#COUNTER") },
                UpdateExpression = "ADD #v :one",
                ExpressionAttributeNames = new() { ["#v"] = "value" },
                ExpressionAttributeValues = new() { [":one"] = new AttributeValue { N = "1" } },
                ReturnValues = ReturnValue.UPDATED_NEW,
            }, ct);
            result = new PaymentResult(PaymentOutcome.Captured, "P" + (699 + long.Parse(counter.Attributes["value"].N, CultureInfo.InvariantCulture)));
        }
        var item = new Dictionary<string, AttributeValue>
        {
            ["pk"] = S("PAYMENT#CAPTURE#" + request.IdempotencyKey),
            ["outcome"] = S(result.Outcome.ToString()),
            ["amountMinor"] = new AttributeValue { N = request.AmountMinor.ToString(CultureInfo.InvariantCulture) },
        };
        if (result.CaptureId is not null) item["captureId"] = S(result.CaptureId);
        try
        {
            await db.PutItemAsync(new PutItemRequest { TableName = tableName, Item = item, ConditionExpression = "attribute_not_exists(pk)" }, ct);
        }
        catch (ConditionalCheckFailedException)
        {
            return await LookupAsync(request.IdempotencyKey, ct); // another request with this key won
        }

        if (fault == "lose-capture-reply-once" && await TryClaimAsync("FAULT#CAPTURE#" + request.IdempotencyKey, ct))
            throw new PaymentTimeoutException("simulated: the capture happened, but its reply was lost");
        return result;
    }

    public async Task<PaymentResult> LookupAsync(string idempotencyKey, CancellationToken ct)
    {
        var response = await db.GetItemAsync(new GetItemRequest
        {
            TableName = tableName,
            Key = new() { ["pk"] = S("PAYMENT#CAPTURE#" + idempotencyKey) },
            ConsistentRead = true,
        }, ct);
        if (response.Item is not { Count: > 0 } item) return new PaymentResult(PaymentOutcome.NotFound, null);
        return new PaymentResult(Enum.Parse<PaymentOutcome>(item["outcome"].S), item.TryGetValue("captureId", out var c) ? c.S : null);
    }

    public Task VoidAuthorizationAsync(string idempotencyKey, string authorizationId, CancellationToken ct) =>
        Record("PAYMENT#VOID#" + idempotencyKey, ("authorizationId", authorizationId), ct);

    public Task RefundAsync(string idempotencyKey, string captureId, long amountMinor, CancellationToken ct) =>
        Record("PAYMENT#REFUND#" + idempotencyKey, ("captureId", captureId), ct);

    private async Task Record(string pk, (string Name, string Value) attribute, CancellationToken ct)
    {
        // Recording twice is harmless: the same key describes the same operation.
        await db.PutItemAsync(new PutItemRequest
        {
            TableName = tableName,
            Item = new() { ["pk"] = S(pk), [attribute.Name] = S(attribute.Value) },
        }, ct);
    }

    private async Task<bool> TryClaimAsync(string pk, CancellationToken ct)
    {
        try
        {
            await db.PutItemAsync(new PutItemRequest { TableName = tableName, Item = new() { ["pk"] = S(pk) }, ConditionExpression = "attribute_not_exists(pk)" }, ct);
            return true;
        }
        catch (ConditionalCheckFailedException) { return false; }
    }

    private static AttributeValue S(string value) => new() { S = value };
}
