using System.Globalization;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using BrightHome.Orders;

namespace BrightHome.OrderFunctions;

/// <summary>
/// A SIMULATED warehouse, so the stage can be deployed without a real partner. It keeps
/// its state in its own DynamoDB table, separate from BrightHome's Orders table, as a
/// real warehouse's data would be. It honors the contract BrightHome relies on: a second
/// request with the same external reference returns the existing reservation.
///
///   WAREHOUSE#STOCK#WH778            available units (seeded when the stack is deployed)
///   WAREHOUSE#RESERVATION#BH1042-RESERVE-1   the reservation made for that reference
///   WAREHOUSE#RESERVATION-ID#R501    the same reservation, found by its id (for shipping)
///   WAREHOUSE#COUNTER                numbers reservations R501, R502, ...
///   FAULT#BH1042                     marks that the teaching fault has fired for an order
/// </summary>
public sealed class DynamoWarehouseSimulator(IAmazonDynamoDB db, string tableName, TimeProvider clock) : IWarehouse, IReservationLedger
{
    public async Task<ReservationResult> ReserveAsync(ReservationRequest request, CancellationToken ct)
    {
        // Same reference as before? Return what was decided then.
        var existing = await GetReservationAsync(request.ExternalReference, ct);
        if (existing is not null) return existing with { AlreadyExisted = true };

        var counter = await db.UpdateItemAsync(new UpdateItemRequest
        {
            TableName = tableName,
            Key = new() { ["pk"] = S("WAREHOUSE#COUNTER") },
            UpdateExpression = "ADD #v :one",
            ExpressionAttributeNames = new() { ["#v"] = "value" },
            ExpressionAttributeValues = new() { [":one"] = new AttributeValue { N = "1" } },
            ReturnValues = ReturnValue.UPDATED_NEW,
        }, ct);
        var reservationId = "R" + (500 + long.Parse(counter.Attributes["value"].N, CultureInfo.InvariantCulture));
        var expiresAt = clock.GetUtcNow().AddMinutes(request.HoldMinutes);

        // Record the reservation and take the stock in one transaction: the reference
        // must be new, and every line must have enough units available.
        var items = new List<TransactWriteItem>
        {
            new() { Put = new Put
            {
                TableName = tableName,
                Item = new()
                {
                    ["pk"] = S("WAREHOUSE#RESERVATION#" + request.ExternalReference),
                    ["outcome"] = S("Reserved"),
                    ["reservationId"] = S(reservationId),
                    ["expiresAt"] = S(expiresAt.ToString("O", CultureInfo.InvariantCulture)),
                },
                ConditionExpression = "attribute_not_exists(pk)",
            }},
        };
        items.Add(new TransactWriteItem { Put = new Put
        {
            TableName = tableName,
            Item = new()
            {
                ["pk"] = S("WAREHOUSE#RESERVATION-ID#" + reservationId),
                ["externalReference"] = S(request.ExternalReference),
                ["expiresAt"] = S(expiresAt.ToString("O", CultureInfo.InvariantCulture)),
            },
        }});
        items.AddRange(request.Lines.Select(line => new TransactWriteItem { Update = new Update
        {
            TableName = tableName,
            Key = new() { ["pk"] = S("WAREHOUSE#STOCK#" + line.Sku) },
            UpdateExpression = "SET available = available - :units",
            ConditionExpression = "available >= :units",
            ExpressionAttributeValues = new() { [":units"] = new AttributeValue { N = line.Units.ToString(CultureInfo.InvariantCulture) } },
        }}));

        try
        {
            await db.TransactWriteItemsAsync(new TransactWriteItemsRequest { TransactItems = items }, ct);
            return new ReservationResult(ReservationOutcome.Reserved, reservationId, expiresAt, AlreadyExisted: false);
        }
        catch (TransactionCanceledException ex) when (ex.CancellationReasons is { Count: > 0 } reasons)
        {
            if (reasons[0].Code == "ConditionalCheckFailed")
            {
                // Another request with the same reference won the race: return its result.
                var winner = await GetReservationAsync(request.ExternalReference, ct);
                if (winner is not null) return winner with { AlreadyExisted = true };
            }
            if (reasons.Skip(2).Any(r => r.Code == "ConditionalCheckFailed"))
                return new ReservationResult(ReservationOutcome.Unavailable, null, null, AlreadyExisted: false);
            throw new WarehouseUnavailableException("the simulated warehouse could not complete the reservation");
        }
    }

    /// <summary>
    /// Accepts a shipment instruction for a reservation that has not expired. The same
    /// external reference, such as BH1042-SHIP-1, returns the same answer.
    ///   WAREHOUSE#SHIPMENT#BH1042-SHIP-1   the accepted instruction
    /// </summary>
    public async Task<ShipmentAcceptance> RequestShipmentAsync(ShipmentRequest request, CancellationToken ct)
    {
        var existing = await db.GetItemAsync(new GetItemRequest
        {
            TableName = tableName,
            Key = new() { ["pk"] = S("WAREHOUSE#SHIPMENT#" + request.ExternalReference) },
            ConsistentRead = true,
        }, ct);
        if (existing.Item is { Count: > 0 }) return new ShipmentAcceptance(ShipmentOutcome.Accepted);

        // The warehouse's own rule: an expired reservation cannot be shipped.
        var reservation = await db.GetItemAsync(new GetItemRequest
        {
            TableName = tableName,
            Key = new() { ["pk"] = S("WAREHOUSE#RESERVATION-ID#" + request.ReservationId) },
            ConsistentRead = true,
        }, ct);
        if (reservation.Item is not { Count: > 0 } found
            || DateTimeOffset.Parse(found["expiresAt"].S, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind) <= clock.GetUtcNow())
            return new ShipmentAcceptance(ShipmentOutcome.ReservationExpired);

        await db.PutItemAsync(new PutItemRequest
        {
            TableName = tableName,
            Item = new() { ["pk"] = S("WAREHOUSE#SHIPMENT#" + request.ExternalReference), ["orderId"] = S(request.OrderId), ["reservationId"] = S(request.ReservationId) },
        }, ct);
        await Mark(found["externalReference"].S, "shipped", ct, ("shipmentReference", request.ExternalReference));
        return new ShipmentAcceptance(ShipmentOutcome.Accepted);
    }

    /// <summary>Returns the stock to sale. Releasing twice under the same reference releases once.</summary>
    public async Task ReleaseAsync(string externalReference, string reservationId, CancellationToken ct)
    {
        try
        {
            await db.PutItemAsync(new PutItemRequest
            {
                TableName = tableName,
                Item = new() { ["pk"] = S("WAREHOUSE#RELEASE#" + externalReference), ["reservationId"] = S(reservationId) },
                ConditionExpression = "attribute_not_exists(pk)",
            }, ct);
        }
        catch (ConditionalCheckFailedException) { return; /* already released */ }
        var byId = await db.GetItemAsync(new GetItemRequest { TableName = tableName, Key = new() { ["pk"] = S("WAREHOUSE#RESERVATION-ID#" + reservationId) }, ConsistentRead = true }, ct);
        if (byId.Item is { Count: > 0 } item) await Mark(item["externalReference"].S, "released", ct);
    }

    private Task Mark(string externalReference, string flag, CancellationToken ct, (string Name, string Value)? also = null) =>
        db.UpdateItemAsync(new UpdateItemRequest
        {
            TableName = tableName,
            Key = new() { ["pk"] = S("WAREHOUSE#RESERVATION#" + externalReference) },
            UpdateExpression = also is null ? $"SET {flag} = :t" : $"SET {flag} = :t, {also.Value.Name} = :v",
            ExpressionAttributeValues = also is null
                ? new() { [":t"] = new AttributeValue { BOOL = true } }
                : new() { [":t"] = new AttributeValue { BOOL = true }, [":v"] = S(also.Value.Value) },
        }, ct);

    /// <summary>The warehouse's list of reservations, for the hourly reconciliation (a scan: fine for a simulator).</summary>
    public async Task<IReadOnlyList<WarehouseReservation>> ListAsync(CancellationToken ct)
    {
        var list = new List<WarehouseReservation>();
        Dictionary<string, AttributeValue>? start = null;
        do
        {
            var page = await db.ScanAsync(new ScanRequest
            {
                TableName = tableName,
                FilterExpression = "begins_with(pk, :p)",
                ExpressionAttributeValues = new() { [":p"] = S("WAREHOUSE#RESERVATION#") },
                ExclusiveStartKey = start,
            }, ct);
            list.AddRange(page.Items.Select(i => new WarehouseReservation(
                i["pk"].S["WAREHOUSE#RESERVATION#".Length..], i["reservationId"].S,
                DateTimeOffset.Parse(i["expiresAt"].S, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
                i.TryGetValue("shipped", out var sh) && sh.BOOL == true, i.TryGetValue("released", out var rl) && rl.BOOL == true,
                i.TryGetValue("shipmentReference", out var sr) ? sr.S : null)));
            start = page.LastEvaluatedKey is { Count: > 0 } k ? k : null;
        } while (start is not null);
        return list;
    }

    /// <summary>Returns true the first time it is called for an order, false afterward.</summary>
    public async Task<bool> TryClaimFaultAsync(string orderId, CancellationToken ct)
    {
        try
        {
            await db.PutItemAsync(new PutItemRequest
            {
                TableName = tableName,
                Item = new() { ["pk"] = S("FAULT#" + orderId) },
                ConditionExpression = "attribute_not_exists(pk)",
            }, ct);
            return true;
        }
        catch (ConditionalCheckFailedException) { return false; }
    }

    private async Task<ReservationResult?> GetReservationAsync(string externalReference, CancellationToken ct)
    {
        var response = await db.GetItemAsync(new GetItemRequest
        {
            TableName = tableName,
            Key = new() { ["pk"] = S("WAREHOUSE#RESERVATION#" + externalReference) },
            ConsistentRead = true,
        }, ct);
        if (response.Item is not { Count: > 0 } item) return null;
        return new ReservationResult(ReservationOutcome.Reserved, item["reservationId"].S,
            DateTimeOffset.Parse(item["expiresAt"].S, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind), AlreadyExisted: true);
    }

    private static AttributeValue S(string value) => new() { S = value };
}
