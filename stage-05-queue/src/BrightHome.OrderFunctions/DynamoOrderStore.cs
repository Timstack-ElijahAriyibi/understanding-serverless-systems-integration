using System.Globalization;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using BrightHome.Orders;

namespace BrightHome.OrderFunctions;

/// <summary>
/// Stores orders in one DynamoDB table whose key attribute is "pk" (Chapter 4).
/// Three kinds of item share the table:
///   COUNTER#ORDER      the order-number counter
///   SUBMISSION#S900    which order a submission key produced, and its fingerprint
///   ORDER#BH1042       the order itself
/// </summary>
public sealed class DynamoOrderStore(IAmazonDynamoDB db, string tableName) : IOrderStore
{
    private const string CounterKey = "COUNTER#ORDER";

    public async Task<long> NextOrderNumberAsync(CancellationToken ct)
    {
        // "ADD" on a number is applied atomically: two requests at the same moment
        // can never receive the same value. If the item does not exist yet, DynamoDB
        // treats the starting value as 0, so the first number returned is 1.
        var response = await db.UpdateItemAsync(new UpdateItemRequest
        {
            TableName = tableName,
            Key = new() { ["pk"] = S(CounterKey) },
            UpdateExpression = "ADD #v :one",
            ExpressionAttributeNames = new() { ["#v"] = "value" },
            ExpressionAttributeValues = new() { [":one"] = new AttributeValue { N = "1" } },
            ReturnValues = ReturnValue.UPDATED_NEW,
        }, ct);
        return long.Parse(response.Attributes["value"].N, CultureInfo.InvariantCulture);
    }

    public async Task<CreateResult> TryCreateAsync(SubmissionRecord submission, OrderRecord order, CancellationToken ct)
    {
        try
        {
            // Both puts succeed together or neither happens. Each is allowed only if
            // no item with that key exists yet: attribute_not_exists(pk).
            await db.TransactWriteItemsAsync(new TransactWriteItemsRequest
            {
                TransactItems =
                [
                    new TransactWriteItem { Put = new Put
                    {
                        TableName = tableName,
                        Item = ToItem(submission),
                        ConditionExpression = "attribute_not_exists(pk)",
                    }},
                    new TransactWriteItem { Put = new Put
                    {
                        TableName = tableName,
                        Item = ToItem(order),
                        ConditionExpression = "attribute_not_exists(pk)",
                    }},
                ],
            }, ct);
            return CreateResult.Created;
        }
        catch (TransactionCanceledException ex)
            when (ex.CancellationReasons is { Count: > 0 } reasons && reasons[0].Code == "ConditionalCheckFailed")
        {
            // The first item, the submission, already exists: this key has been used.
            return CreateResult.SubmissionAlreadyExists;
        }
        // Any other cancellation (for example two transactions touching the same
        // item at the same instant) is rethrown. OrderService then replies 503, and
        // the caller retries with the same submission key, which is safe.
    }

    public async Task<SubmissionRecord?> GetSubmissionAsync(string submissionKey, CancellationToken ct)
    {
        var item = await GetAsync("SUBMISSION#" + submissionKey, ct);
        return item is null ? null : new SubmissionRecord(
            submissionKey, Str(item, "orderId"), Str(item, "requestFingerprint"), Time(item, "createdAt"));
    }

    public async Task<OrderRecord?> GetOrderAsync(string orderId, CancellationToken ct)
    {
        var item = await GetAsync("ORDER#" + orderId, ct);
        if (item is null) return null;

        var address = item["deliveryAddress"].M ?? [];
        return new OrderRecord(
            OrderId: Str(item, "orderId"),
            CustomerId: Str(item, "customerId"),
            SubmissionKey: Str(item, "submissionKey"),
            Items: (item["items"].L ?? []).Select(l => l.M ?? []).Select(m => new PricedLine(
                Str(m, "productCode"),
                int.Parse(m["quantity"].N, CultureInfo.InvariantCulture),
                Money(m, "unitPrice"))).ToList(),
            SalesTax: Money(item, "salesTax"),
            DeliveryCharge: Money(item, "deliveryCharge"),
            Total: Money(item, "total"),
            Currency: Str(item, "currency"),
            DeliveryAddress: new DeliveryAddress(Str(address, "line1"), Str(address, "city"), Str(address, "state"), Str(address, "zipCode"), Str(address, "country")),
            PaymentAuthorization: Str(item, "paymentAuthorization"),
            Status: Str(item, "status"),
            CreatedAt: Time(item, "createdAt"),
            UpdatedAt: Time(item, "updatedAt"),
            Revision: int.Parse(item["revision"].N, CultureInfo.InvariantCulture),
            Reservation: item.TryGetValue("reservationId", out var rid)
                ? new ReservationRecord(rid.S, Time(item, "reservationExpiresAt"))
                : null);
    }

    public async Task<bool> TryUpdateStatusAsync(string orderId, int expectedRevision, string newStatus,
        ReservationRecord? reservation, DateTimeOffset now, CancellationToken ct)
    {
        var set = "SET #status = :status, updatedAt = :now, revision = :next";
        var values = new Dictionary<string, AttributeValue>
        {
            [":status"] = S(newStatus),
            [":now"] = S(now.ToString("O", CultureInfo.InvariantCulture)),
            [":next"] = new AttributeValue { N = (expectedRevision + 1).ToString(CultureInfo.InvariantCulture) },
            [":expected"] = new AttributeValue { N = expectedRevision.ToString(CultureInfo.InvariantCulture) },
        };
        if (reservation is not null)
        {
            set += ", reservationId = :rid, reservationExpiresAt = :rexp";
            values[":rid"] = S(reservation.ReservationId);
            values[":rexp"] = S(reservation.ExpiresAt.ToString("O", CultureInfo.InvariantCulture));
        }
        try
        {
            // The condition makes the update safe against a stale or repeated change:
            // it only applies if nobody has changed the order since we read it.
            await db.UpdateItemAsync(new UpdateItemRequest
            {
                TableName = tableName,
                Key = new() { ["pk"] = S("ORDER#" + orderId) },
                UpdateExpression = set,
                ConditionExpression = "revision = :expected",
                ExpressionAttributeNames = new() { ["#status"] = "status" },
                ExpressionAttributeValues = values,
            }, ct);
            return true;
        }
        catch (ConditionalCheckFailedException)
        {
            return false;
        }
    }

    private async Task<Dictionary<string, AttributeValue>?> GetAsync(string pk, CancellationToken ct)
    {
        // A strongly consistent read returns the latest successful write, which is
        // what we need straight after a transaction has been refused.
        var response = await db.GetItemAsync(new GetItemRequest
        {
            TableName = tableName,
            Key = new() { ["pk"] = S(pk) },
            ConsistentRead = true,
        }, ct);
        return response.Item is { Count: > 0 } item ? item : null;
    }

    private static Dictionary<string, AttributeValue> ToItem(SubmissionRecord s) => new()
    {
        ["pk"] = S("SUBMISSION#" + s.SubmissionKey),
        ["type"] = S("Submission"),
        ["orderId"] = S(s.OrderId),
        ["requestFingerprint"] = S(s.RequestFingerprint),
        ["createdAt"] = S(s.CreatedAt.ToString("O", CultureInfo.InvariantCulture)),
    };

    private static Dictionary<string, AttributeValue> ToItem(OrderRecord o) => new()
    {
        ["pk"] = S("ORDER#" + o.OrderId),
        ["type"] = S("Order"),
        ["orderId"] = S(o.OrderId),
        ["customerId"] = S(o.CustomerId),
        ["submissionKey"] = S(o.SubmissionKey),
        ["items"] = new AttributeValue
        {
            L = o.Items.Select(i => new AttributeValue
            {
                M = new()
                {
                    ["productCode"] = S(i.ProductCode),
                    ["quantity"] = new AttributeValue { N = i.Quantity.ToString(CultureInfo.InvariantCulture) },
                    ["unitPrice"] = S(Pricing.Format(i.UnitPrice)),
                },
            }).ToList(),
        },
        // Amounts are stored as text with two decimal places, so nothing is rounded on the way in or out.
        ["salesTax"] = S(Pricing.Format(o.SalesTax)),
        ["deliveryCharge"] = S(Pricing.Format(o.DeliveryCharge)),
        ["total"] = S(Pricing.Format(o.Total)),
        ["currency"] = S(o.Currency),
        ["deliveryAddress"] = new AttributeValue
        {
            M = new()
            {
                ["line1"] = S(o.DeliveryAddress.Line1),
                ["city"] = S(o.DeliveryAddress.City),
                ["state"] = S(o.DeliveryAddress.State),
                ["zipCode"] = S(o.DeliveryAddress.ZipCode),
                ["country"] = S(o.DeliveryAddress.Country),
            },
        },
        ["paymentAuthorization"] = S(o.PaymentAuthorization),
        ["status"] = S(o.Status),
        ["createdAt"] = S(o.CreatedAt.ToString("O", CultureInfo.InvariantCulture)),
        ["updatedAt"] = S(o.UpdatedAt.ToString("O", CultureInfo.InvariantCulture)),
        ["revision"] = new AttributeValue { N = o.Revision.ToString(CultureInfo.InvariantCulture) },
    };

    private static AttributeValue S(string value) => new() { S = value };
    private static string Str(Dictionary<string, AttributeValue> item, string name) => item[name].S;
    private static decimal Money(Dictionary<string, AttributeValue> item, string name) =>
        decimal.Parse(item[name].S, CultureInfo.InvariantCulture);
    private static DateTimeOffset Time(Dictionary<string, AttributeValue> item, string name) =>
        DateTimeOffset.Parse(item[name].S, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);
}
