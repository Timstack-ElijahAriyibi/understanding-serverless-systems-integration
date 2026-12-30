using System.Globalization;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using BrightHome.Orders;

namespace BrightHome.OrderFunctions;

internal static class Ttl
{
    /// <summary>DynamoDB TTL wants a number: seconds since 1970.</summary>
    public static AttributeValue Epoch(DateTimeOffset at) => new() { N = at.ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture) };
}

/// <summary>SIMULATED customer application: email addresses kept in the partner-simulation table.</summary>
public sealed class DynamoCustomerDirectory(IAmazonDynamoDB db, string tableName) : ICustomerDirectory
{
    public async Task<string?> GetEmailAsync(string customerId, CancellationToken ct)
    {
        var r = await db.GetItemAsync(new GetItemRequest { TableName = tableName, Key = new() { ["pk"] = new AttributeValue { S = "CUSTOMER#" + customerId } } }, ct);
        return r.Item is { Count: > 0 } item && item.TryGetValue("email", out var e) ? e.S : null;
    }
}

/// <summary>
/// SIMULATED email provider: instead of sending, it records each email in the
/// partner-simulation table (EMAIL#BH1042#E100#...) so you can see what would have gone out.
/// </summary>
public sealed class DynamoEmailSimulator(IAmazonDynamoDB db, string tableName, TimeProvider clock) : IEmailSender
{
    public Task SendAsync(string to, string subject, string body, string reference, CancellationToken ct) =>
        db.PutItemAsync(new PutItemRequest
        {
            TableName = tableName,
            Item = new()
            {
                ["pk"] = new AttributeValue { S = $"EMAIL#{subject.Split(' ')[^1]}#{reference}#{Guid.NewGuid():N}" },
                ["to"] = new AttributeValue { S = to },
                ["subject"] = new AttributeValue { S = subject },
                ["body"] = new AttributeValue { S = body },
                ["sentAt"] = new AttributeValue { S = clock.GetUtcNow().ToString("O", CultureInfo.InvariantCulture) },
            },
        }, ct);
}

/// <summary>The notifier's own table: the highest revision each customer has been told about.</summary>
public sealed class DynamoNotificationLog(IAmazonDynamoDB db, string tableName, TimeProvider clock) : INotificationLog
{
    public async Task<int> GetLastRevisionAsync(string orderId, CancellationToken ct)
    {
        var r = await db.GetItemAsync(new GetItemRequest { TableName = tableName, Key = new() { ["pk"] = new AttributeValue { S = "NOTIFIED#" + orderId } }, ConsistentRead = true }, ct);
        return r.Item is { Count: > 0 } item ? int.Parse(item["lastRevision"].N, CultureInfo.InvariantCulture) : 0;
    }

    public async Task RecordAsync(string orderId, int revision, string eventId, CancellationToken ct)
    {
        try
        {
            await db.UpdateItemAsync(new UpdateItemRequest
            {
                TableName = tableName,
                Key = new() { ["pk"] = new AttributeValue { S = "NOTIFIED#" + orderId } },
                // expiresAt: the table's TTL removes the record after 60 days (CustomerNotifier.DuplicateProtection).
                UpdateExpression = "SET lastRevision = :rev, lastEventId = :eid, expiresAt = :exp",
                // Only ever raise the revision, even if two copies race.
                ConditionExpression = "attribute_not_exists(lastRevision) OR lastRevision < :rev",
                ExpressionAttributeValues = new()
                {
                    [":rev"] = new AttributeValue { N = revision.ToString(CultureInfo.InvariantCulture) },
                    [":eid"] = new AttributeValue { S = eventId },
                    [":exp"] = Ttl.Epoch(clock.GetUtcNow() + CustomerNotifier.DuplicateProtection),
                },
            }, ct);
        }
        catch (ConditionalCheckFailedException) { /* a newer or equal revision is already recorded */ }
    }
}

/// <summary>The reporting team's own table: SEEN#E100 items and counters, updated in one transaction.</summary>
public sealed class DynamoReportingStore(IAmazonDynamoDB db, string tableName, TimeProvider clock) : IReportingStore
{
    public async Task<bool> TryCountOnceAsync(string eventId, IReadOnlyDictionary<string, int> increments, CancellationToken ct)
    {
        var items = new List<TransactWriteItem>
        {
            new() { Put = new Put
            {
                TableName = tableName,
                // expiresAt: the table's TTL removes the record after 30 days (ReportingWorker.DuplicateProtection).
                Item = new() { ["pk"] = new AttributeValue { S = "SEEN#" + eventId }, ["expiresAt"] = Ttl.Epoch(clock.GetUtcNow() + ReportingWorker.DuplicateProtection) },
                ConditionExpression = "attribute_not_exists(pk)",
            }},
        };
        items.AddRange(increments.Select(kv => new TransactWriteItem { Update = new Update
        {
            TableName = tableName,
            Key = new() { ["pk"] = new AttributeValue { S = kv.Key } },
            UpdateExpression = "ADD #c :n",
            ExpressionAttributeNames = new() { ["#c"] = "count" },
            ExpressionAttributeValues = new() { [":n"] = new AttributeValue { N = kv.Value.ToString(CultureInfo.InvariantCulture) } },
        }}));
        try
        {
            await db.TransactWriteItemsAsync(new TransactWriteItemsRequest { TransactItems = items }, ct);
            return true;
        }
        catch (TransactionCanceledException ex) when (ex.CancellationReasons is { Count: > 0 } r && r[0].Code == "ConditionalCheckFailed")
        {
            return false; // already counted
        }
    }
}
