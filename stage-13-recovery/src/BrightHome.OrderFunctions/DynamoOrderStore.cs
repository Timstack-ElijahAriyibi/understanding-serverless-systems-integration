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
///   COUNTER#EVENT      numbers events E100, E101, ...
///   OUTBOX#E100        news waiting to be published (Chapter 6)
///
/// Pending outbox items also carry gsi1pk = OUTBOX#PENDING and gsi1sk = the time the
/// news occurred, which puts them in a small index called "pending" that the sweep
/// queries. Marking an item Sent removes those two attributes, so it leaves the index.
/// </summary>
public sealed class DynamoOrderStore(IAmazonDynamoDB db, string tableName) : IOrderStore, IOutboxStore, IReceivedOrders
{
    private const string CounterKey = "COUNTER#ORDER";
    /// <summary>A sparse index holding only orders that are still Received (Chapter 13 stage).</summary>
    public const string ReceivedIndex = "received";
    public const string ReceivedPartition = "RECEIVED";
    public const string PendingIndex = "pending";
    public const string PendingPartition = "OUTBOX#PENDING";

    public Task<long> NextOrderNumberAsync(CancellationToken ct) => NextAsync(CounterKey, ct);

    public Task<long> NextEventNumberAsync(CancellationToken ct) => NextAsync("COUNTER#EVENT", ct);

    private async Task<long> NextAsync(string counterKey, CancellationToken ct)
    {
        // "ADD" on a number is applied atomically: two requests at the same moment
        // can never receive the same value. If the item does not exist yet, DynamoDB
        // treats the starting value as 0, so the first number returned is 1.
        var response = await db.UpdateItemAsync(new UpdateItemRequest
        {
            TableName = tableName,
            Key = new() { ["pk"] = S(counterKey) },
            UpdateExpression = "ADD #v :one",
            ExpressionAttributeNames = new() { ["#v"] = "value" },
            ExpressionAttributeValues = new() { [":one"] = new AttributeValue { N = "1" } },
            ReturnValues = ReturnValue.UPDATED_NEW,
        }, ct);
        return long.Parse(response.Attributes["value"].N, CultureInfo.InvariantCulture);
    }

    public async Task<CreateResult> TryCreateAsync(SubmissionRecord submission, OrderRecord order, OutboxRecord outbox, CancellationToken ct)
    {
        try
        {
            // All three puts succeed together or none happens. Each is allowed only if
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
                    new TransactWriteItem { Put = new Put
                    {
                        TableName = tableName,
                        Item = ToItem(outbox),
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
                : null,
            PaymentCaptureId: Optional(item, "paymentCaptureId"),
            ShipmentId: Optional(item, "shipmentId"),
            TrackingNumber: Optional(item, "trackingNumber"),
            HoldReason: Optional(item, "holdReason"));
    }

    public async Task<bool> TryTransitionAsync(string orderId, int expectedRevision, string newStatus,
        OrderChanges changes, IReadOnlyList<OutboxRecord> events, DateTimeOffset now, CancellationToken ct)
    {
        var set = "SET #status = :status, updatedAt = :now, revision = :next";
        // Every move takes the order out of Received, so it leaves the sparse "received" index.
        const string remove = " REMOVE gsi2pk, gsi2sk";
        var values = new Dictionary<string, AttributeValue>
        {
            [":status"] = S(newStatus),
            [":now"] = S(now.ToString("O", CultureInfo.InvariantCulture)),
            [":next"] = new AttributeValue { N = (expectedRevision + 1).ToString(CultureInfo.InvariantCulture) },
            [":expected"] = new AttributeValue { N = expectedRevision.ToString(CultureInfo.InvariantCulture) },
        };
        if (changes.Reservation is not null)
        {
            set += ", reservationId = :rid, reservationExpiresAt = :rexp";
            values[":rid"] = S(changes.Reservation.ReservationId);
            values[":rexp"] = S(changes.Reservation.ExpiresAt.ToString("O", CultureInfo.InvariantCulture));
        }
        void Optional(string attribute, string? value)
        {
            if (value is null) return;
            set += $", {attribute} = :{attribute}";
            values[":" + attribute] = S(value);
        }
        Optional("paymentCaptureId", changes.PaymentCaptureId);
        Optional("shipmentId", changes.ShipmentId);
        Optional("trackingNumber", changes.TrackingNumber);
        Optional("holdReason", changes.HoldReason);

        // The change and its news, together. The condition makes the change safe against a
        // stale or repeated step: it applies only if nobody has changed the order since we read it.
        var items = new List<TransactWriteItem>
        {
            new() { Update = new Update
            {
                TableName = tableName,
                Key = new() { ["pk"] = S("ORDER#" + orderId) },
                UpdateExpression = set + remove,
                ConditionExpression = "revision = :expected",
                ExpressionAttributeNames = new() { ["#status"] = "status" },
                ExpressionAttributeValues = values,
            }},
        };
        items.AddRange(events.Select(e => new TransactWriteItem { Put = new Put
        {
            TableName = tableName,
            Item = ToItem(e),
            ConditionExpression = "attribute_not_exists(pk)",
        }}));
        try
        {
            await db.TransactWriteItemsAsync(new TransactWriteItemsRequest { TransactItems = items }, ct);
            return true;
        }
        catch (TransactionCanceledException ex)
            when (ex.CancellationReasons is { Count: > 0 } reasons && reasons[0].Code == "ConditionalCheckFailed")
        {
            return false;
        }
    }

    public async Task<IReadOnlyList<string>> StillReceivedSinceAsync(DateTimeOffset cutoff, CancellationToken ct)
    {
        // Every page, not just the first: the oldest 100 orders could otherwise hide all the
        // others for as long as they stay Received (for example, while their workflows run).
        var found = new List<string>();
        Dictionary<string, AttributeValue>? start = null;
        do
        {
            var response = await db.QueryAsync(new QueryRequest
            {
                TableName = tableName,
                IndexName = ReceivedIndex,
                KeyConditionExpression = "gsi2pk = :p AND gsi2sk <= :cutoff",
                ExpressionAttributeValues = new()
                {
                    [":p"] = S(ReceivedPartition),
                    [":cutoff"] = S(cutoff.ToString("O", CultureInfo.InvariantCulture)),
                },
                Limit = 100,
                ExclusiveStartKey = start,
            }, ct);
            // Index keys are "ORDER#BH1042"; the order reference follows the prefix.
            found.AddRange((response.Items ?? []).Select(i => i["pk"].S["ORDER#".Length..]));
            start = response.LastEvaluatedKey is { Count: > 0 } k ? k : null;
        } while (start is not null);
        return found;
    }

    public async Task<IReadOnlyList<OutboxRecord>> GetPendingAsync(DateTimeOffset cutoff, int limit, CancellationToken ct)
    {
        var response = await db.QueryAsync(new QueryRequest
        {
            TableName = tableName,
            IndexName = PendingIndex,
            KeyConditionExpression = "gsi1pk = :p AND gsi1sk <= :cutoff",
            ExpressionAttributeValues = new()
            {
                [":p"] = S(PendingPartition),
                [":cutoff"] = S(cutoff.ToString("O", CultureInfo.InvariantCulture)),
            },
            Limit = limit,
        }, ct);
        return (response.Items ?? []).Select(FromOutboxItem).ToList();
    }

    public async Task<bool> TryMarkSentAsync(string eventId, DateTimeOffset now, CancellationToken ct)
    {
        try
        {
            await db.UpdateItemAsync(new UpdateItemRequest
            {
                TableName = tableName,
                Key = new() { ["pk"] = S("OUTBOX#" + eventId) },
                // Leave the pending index, and let DynamoDB's time-to-live feature remove
                // the item after 30 days (Chapter 6, exercise 3).
                UpdateExpression = "SET publishStatus = :sent, sentAt = :now, expiresAt = :ttl REMOVE gsi1pk, gsi1sk",
                ConditionExpression = "publishStatus = :pending",
                ExpressionAttributeValues = new()
                {
                    [":sent"] = S("Sent"),
                    [":pending"] = S("Pending"),
                    [":now"] = S(now.ToString("O", CultureInfo.InvariantCulture)),
                    [":ttl"] = new AttributeValue { N = now.AddDays(30).ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture) },
                },
            }, ct);
            return true;
        }
        catch (ConditionalCheckFailedException)
        {
            return false;
        }
    }

    /// <summary>Reads an outbox item, from a query result or from a stream record converted to SDK form.</summary>
    public static OutboxRecord FromOutboxItem(Dictionary<string, AttributeValue> item) => new(
        EventId: Str(item, "eventId"),
        EventType: Str(item, "eventType"),
        OrderId: Str(item, "orderId"),
        OrderRevision: int.Parse(item["orderRevision"].N, CultureInfo.InvariantCulture),
        SchemaVersion: Str(item, "schemaVersion"),
        OccurredAt: Time(item, "occurredAt"),
        Detail: Str(item, "detail"),
        PublishStatus: Str(item, "publishStatus"));

    private static Dictionary<string, AttributeValue> ToItem(OutboxRecord e) => new()
    {
        ["pk"] = S("OUTBOX#" + e.EventId),
        ["type"] = S("Outbox"),
        ["eventId"] = S(e.EventId),
        ["eventType"] = S(e.EventType),
        ["orderId"] = S(e.OrderId),
        ["orderRevision"] = new AttributeValue { N = e.OrderRevision.ToString(CultureInfo.InvariantCulture) },
        ["schemaVersion"] = S(e.SchemaVersion),
        ["occurredAt"] = S(e.OccurredAt.ToString("O", CultureInfo.InvariantCulture)),
        ["detail"] = S(e.Detail),
        ["publishStatus"] = S("Pending"),
        ["gsi1pk"] = S(PendingPartition),
        ["gsi1sk"] = S(e.OccurredAt.ToString("O", CultureInfo.InvariantCulture)),
    };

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

    private static Dictionary<string, AttributeValue> ToItem(OrderRecord o)
    {
        var item = BaseItem(o);
        if (o.Status == "Received")
        {
            item["gsi2pk"] = S(ReceivedPartition);
            item["gsi2sk"] = S(o.CreatedAt.ToString("O", CultureInfo.InvariantCulture));
        }
        if (o.Reservation is not null)
        {
            item["reservationId"] = S(o.Reservation.ReservationId);
            item["reservationExpiresAt"] = S(o.Reservation.ExpiresAt.ToString("O", CultureInfo.InvariantCulture));
        }
        foreach (var (name, value) in new[] { ("paymentCaptureId", o.PaymentCaptureId), ("shipmentId", o.ShipmentId), ("trackingNumber", o.TrackingNumber), ("holdReason", o.HoldReason) })
            if (value is not null) item[name] = S(value);
        return item;
    }

    private static Dictionary<string, AttributeValue> BaseItem(OrderRecord o) => new()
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
    private static string? Optional(Dictionary<string, AttributeValue> item, string name) =>
        item.TryGetValue(name, out var v) ? v.S : null;
    private static string Str(Dictionary<string, AttributeValue> item, string name) => item[name].S;
    private static decimal Money(Dictionary<string, AttributeValue> item, string name) =>
        decimal.Parse(item[name].S, CultureInfo.InvariantCulture);
    private static DateTimeOffset Time(Dictionary<string, AttributeValue> item, string name) =>
        DateTimeOffset.Parse(item[name].S, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);
}
