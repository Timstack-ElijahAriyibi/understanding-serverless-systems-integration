using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.Runtime;
using BrightHome.Orders;

namespace BrightHome.OrderFunctions.Tests;

/// <summary>
/// Runs DynamoOrderStore against a local DynamoDB-compatible endpoint, such as
/// moto (pip install "moto[server]"; moto_server -p 5001) or DynamoDB Local.
/// Set BRIGHTHOME_DYNAMODB_ENDPOINT (scripts/check-stage.sh passes BRIGHTHOME_AWS_ENDPOINT through), for example http://127.0.0.1:5001, to run them.
/// Without it, these tests are reported as skipped, and in CI they fail. A local imitation is not AWS: these
/// tests show that the SDK calls are well formed and behave as designed there.
/// </summary>
public class DynamoOrderStoreTests
{
    private static readonly string? Endpoint =
        Environment.GetEnvironmentVariable("BRIGHTHOME_DYNAMODB_ENDPOINT") is { Length: > 0 } e ? e : null;

    private static async Task<DynamoOrderStore> NewStoreAsync()
    {
        var client = new AmazonDynamoDBClient(new BasicAWSCredentials("test", "test"),
            new AmazonDynamoDBConfig { ServiceURL = Endpoint, AuthenticationRegion = "us-east-2" });
        var table = "Orders-" + Guid.NewGuid().ToString("N")[..8];
        await client.CreateTableAsync(new CreateTableRequest
        {
            TableName = table,
            KeySchema = [new KeySchemaElement("pk", KeyType.HASH)],
            AttributeDefinitions = [new AttributeDefinition("pk", ScalarAttributeType.S)],
            BillingMode = BillingMode.PAY_PER_REQUEST,
        });
        return new DynamoOrderStore(client, table);
    }

    private static (SubmissionRecord, OrderRecord) Records(string key, string orderId, string fingerprint)
    {
        var now = new DateTimeOffset(2026, 10, 13, 14, 2, 15, TimeSpan.Zero);
        return (new SubmissionRecord(key, orderId, fingerprint, now),
            new OrderRecord(orderId, "C2207", key, [new PricedLine("LAMP01", 1, 24.50m)], 1.72m, 5.00m, 31.22m, "USD",
                new DeliveryAddress("14 Orchard Row", "Columbus", "OH", "43215-1204", "US"), "PA311", "Received", now, now, 1));
    }

    [SkippableFact]
    public async Task Counter_starts_at_one_and_increases()
    {
        LocalAws.Require(Endpoint);
        var store = await NewStoreAsync();
        Assert.Equal(1, await store.NextOrderNumberAsync(default));
        Assert.Equal(2, await store.NextOrderNumberAsync(default));
    }

    [SkippableFact]
    public async Task Second_create_with_same_submission_key_writes_nothing()
    {
        LocalAws.Require(Endpoint);
        var store = await NewStoreAsync();
        var (s1, o1) = Records("S900", "BH1042", "abc");
        var (s2, o2) = Records("S900", "BH1043", "abc");

        Assert.Equal(CreateResult.Created, await store.TryCreateAsync(s1, o1, default));
        Assert.Equal(CreateResult.SubmissionAlreadyExists, await store.TryCreateAsync(s2, o2, default));

        // The cancelled transaction must not have written the second order item.
        Assert.Null(await store.GetOrderAsync("BH1043", default));
        var saved = await store.GetOrderAsync("BH1042", default);
        Assert.NotNull(saved);
        Assert.Equal(31.22m, saved!.Total);
        Assert.Equal("43215-1204", saved.DeliveryAddress.ZipCode);
        Assert.Equal("BH1042", (await store.GetSubmissionAsync("S900", default))!.OrderId);
    }
}
