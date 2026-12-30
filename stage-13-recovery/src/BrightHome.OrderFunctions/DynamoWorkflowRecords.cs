using System.Globalization;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using BrightHome.Orders;

namespace BrightHome.OrderFunctions;

/// <summary>
/// What the workflow tasks keep beside the order, in the Orders table (Chapter 9):
///   DISPATCHNOTICE#BH1042-SHIP-1   the warehouse's notice, written once, before anything else;
///                                  appliedAt is added once the workflow has received it
///   SHIPMENT#BH1042-SHIP-1         the warehouse's acceptance of that shipment attempt
///   TASKTOKEN#BH1042-SHIP-1        the token the workflow is waiting on
///   OPERATION#BH1042-REFUND-1      a financial operation and the evidence for its state
/// None of these keys starts with OUTBOX#, so the change stream filter ignores them.
/// </summary>
public sealed class DynamoWorkflowRecords(IAmazonDynamoDB db, string tableName) : IWorkflowRecords
{
    public async Task<bool> TryRecordDispatchNoticeAsync(DispatchNotice notice, CancellationToken ct)
    {
        try
        {
            await db.PutItemAsync(new PutItemRequest
            {
                TableName = tableName,
                Item = new()
                {
                    ["pk"] = S("DISPATCHNOTICE#" + notice.ShipmentKey),
                    ["orderId"] = S(notice.OrderId),
                    ["shipmentId"] = S(notice.ShipmentId),
                    ["trackingNumber"] = S(notice.TrackingNumber),
                    ["receivedAt"] = S(notice.ReceivedAt.ToString("O", CultureInfo.InvariantCulture)),
                },
                ConditionExpression = "attribute_not_exists(pk)", // only the first copy is recorded
            }, ct);
            return true;
        }
        catch (ConditionalCheckFailedException) { return false; }
    }

    public async Task<DispatchNotice?> GetDispatchNoticeAsync(string shipmentKey, CancellationToken ct)
    {
        var item = await GetAsync("DISPATCHNOTICE#" + shipmentKey, ct);
        return item is null ? null : new DispatchNotice(shipmentKey, item["orderId"].S, item["shipmentId"].S, item["trackingNumber"].S,
            DateTimeOffset.Parse(item["receivedAt"].S, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
            item.TryGetValue("appliedAt", out var a) ? DateTimeOffset.Parse(a.S, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind) : null);
    }

    public Task MarkDispatchNoticeAppliedAsync(string shipmentKey, DateTimeOffset appliedAt, CancellationToken ct) =>
        db.UpdateItemAsync(new UpdateItemRequest
        {
            TableName = tableName,
            Key = new() { ["pk"] = S("DISPATCHNOTICE#" + shipmentKey) },
            UpdateExpression = "SET appliedAt = if_not_exists(appliedAt, :t)",
            ConditionExpression = "attribute_exists(pk)",
            ExpressionAttributeValues = new() { [":t"] = S(appliedAt.ToString("O", CultureInfo.InvariantCulture)) },
        }, ct);

    public async Task SaveAcceptedShipmentAsync(AcceptedShipment shipment, CancellationToken ct)
    {
        try
        {
            await db.PutItemAsync(new PutItemRequest
            {
                TableName = tableName,
                Item = new()
                {
                    ["pk"] = S("SHIPMENT#" + shipment.ShipmentKey),
                    ["orderId"] = S(shipment.OrderId),
                    ["reservationId"] = S(shipment.ReservationId),
                    ["acceptedAt"] = S(shipment.AcceptedAt.ToString("O", CultureInfo.InvariantCulture)),
                },
                ConditionExpression = "attribute_not_exists(pk)", // the first acceptance is the evidence
            }, ct);
        }
        catch (ConditionalCheckFailedException) { /* already recorded */ }
    }

    public async Task<AcceptedShipment?> GetAcceptedShipmentAsync(string shipmentKey, CancellationToken ct)
    {
        var item = await GetAsync("SHIPMENT#" + shipmentKey, ct);
        return item is null ? null : new AcceptedShipment(shipmentKey, item["orderId"].S, item["reservationId"].S,
            DateTimeOffset.Parse(item["acceptedAt"].S, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind));
    }

    public Task SaveTaskTokenAsync(string shipmentKey, string taskToken, CancellationToken ct) =>
        db.PutItemAsync(new PutItemRequest
        {
            TableName = tableName,
            Item = new() { ["pk"] = S("TASKTOKEN#" + shipmentKey), ["taskToken"] = S(taskToken) },
        }, ct);

    public async Task<string?> GetTaskTokenAsync(string shipmentKey, CancellationToken ct) =>
        (await GetAsync("TASKTOKEN#" + shipmentKey, ct))?["taskToken"].S;

    public async Task<bool> SaveOperationAsync(OperationRecord operation, CancellationToken ct)
    {
        var item = new Dictionary<string, AttributeValue>
        {
            ["pk"] = S("OPERATION#" + operation.OperationKey),
            ["kind"] = S(operation.Kind),
            ["orderId"] = S(operation.OrderId),
            ["state"] = S(operation.State),
            ["updatedAt"] = S(operation.UpdatedAt.ToString("O", CultureInfo.InvariantCulture)),
        };
        if (operation.ProviderReference is not null) item["providerReference"] = S(operation.ProviderReference);
        try
        {
            await db.PutItemAsync(new PutItemRequest
            {
                TableName = tableName,
                Item = item,
                // A final state is never overwritten, even by a slower copy of the same task.
                ConditionExpression = "attribute_not_exists(pk) OR NOT (#state IN (:confirmed, :declined))",
                ExpressionAttributeNames = new() { ["#state"] = "state" },
                ExpressionAttributeValues = new() { [":confirmed"] = S("Confirmed"), [":declined"] = S("Declined") },
            }, ct);
            return true;
        }
        catch (ConditionalCheckFailedException) { return false; }
    }

    public async Task<OperationRecord?> GetOperationAsync(string operationKey, CancellationToken ct)
    {
        var item = await GetAsync("OPERATION#" + operationKey, ct);
        return item is null ? null : new OperationRecord(operationKey, item["kind"].S, item["orderId"].S, item["state"].S,
            item.TryGetValue("providerReference", out var r) ? r.S : null,
            DateTimeOffset.Parse(item["updatedAt"].S, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind));
    }

    private async Task<Dictionary<string, AttributeValue>?> GetAsync(string pk, CancellationToken ct)
    {
        var response = await db.GetItemAsync(new GetItemRequest { TableName = tableName, Key = new() { ["pk"] = S(pk) }, ConsistentRead = true }, ct);
        return response.Item is { Count: > 0 } item ? item : null;
    }

    private static AttributeValue S(string value) => new() { S = value };
}
