using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.Runtime;
using Amazon.SQS;
using BrightHome.Orders;

namespace BrightHome.OrderFunctions.Tests;

/// <summary>
/// Runs the stage's AWS SDK code against a local AWS imitation such as moto
/// (pip install "moto[server]"; moto_server -p 5001). Set BRIGHTHOME_DYNAMODB_ENDPOINT
/// to its address; scripts/check-stage.sh does this from BRIGHTHOME_AWS_ENDPOINT.
/// Without it, these tests are reported as skipped, and in CI they fail. moto is not AWS.
/// </summary>
public class AwsIntegrationTests
{
    internal static readonly string? Endpoint =
        Environment.GetEnvironmentVariable("BRIGHTHOME_DYNAMODB_ENDPOINT") is { Length: > 0 } e ? e : null;

    internal static readonly BasicAWSCredentials Creds = new("test", "test");

    internal static AmazonDynamoDBClient Dynamo() =>
        new(Creds, new AmazonDynamoDBConfig { ServiceURL = Endpoint, AuthenticationRegion = "us-east-2" });

    internal static async Task<string> NewTableAsync(AmazonDynamoDBClient client)
    {
        var table = "T-" + Guid.NewGuid().ToString("N")[..8];
        await client.CreateTableAsync(new CreateTableRequest
        {
            TableName = table,
            KeySchema = [new KeySchemaElement("pk", KeyType.HASH)],
            AttributeDefinitions = [new AttributeDefinition("pk", ScalarAttributeType.S)],
            BillingMode = BillingMode.PAY_PER_REQUEST,
        });
        return table;
    }

    [SkippableFact]
    public async Task Warehouse_simulator_honors_the_external_reference_and_the_stock_level()
    {
        LocalAws.Require(Endpoint);
        var client = Dynamo();
        var table = await NewTableAsync(client);
        await client.PutItemAsync(table, new Dictionary<string, AttributeValue>
        {
            ["pk"] = new() { S = "WAREHOUSE#STOCK#WH778" }, ["available"] = new() { N = "1" },
        });
        var warehouse = new DynamoWarehouseSimulator(client, table, TimeProvider.System);
        var lamp = new ReservationRequest("BH1042-RESERVE-1", [new WarehouseLine("WH778", 1)], 30);

        var first = await warehouse.ReserveAsync(lamp, default);
        var repeat = await warehouse.ReserveAsync(lamp, default);
        var other = await warehouse.ReserveAsync(lamp with { ExternalReference = "BH1043-RESERVE-1" }, default);

        Assert.Equal(ReservationOutcome.Reserved, first.Outcome);
        Assert.Equal("R501", first.ReservationId);
        Assert.True(repeat.AlreadyExisted);
        Assert.Equal("R501", repeat.ReservationId);
        Assert.Equal(ReservationOutcome.Unavailable, other.Outcome); // the only lamp is taken

        var stock = await client.GetItemAsync(table, new Dictionary<string, AttributeValue> { ["pk"] = new() { S = "WAREHOUSE#STOCK#WH778" } });
        Assert.Equal("0", stock.Item["available"].N);
    }

    [SkippableFact]
    public async Task Teaching_fault_fires_once_per_order()
    {
        LocalAws.Require(Endpoint);
        var client = Dynamo();
        var warehouse = new DynamoWarehouseSimulator(client, await NewTableAsync(client), TimeProvider.System);
        Assert.True(await warehouse.TryClaimFaultAsync("BH1042", default));
        Assert.False(await warehouse.TryClaimFaultAsync("BH1042", default));
    }

    [SkippableFact]
    public async Task Status_update_applies_only_at_the_expected_revision()
    {
        LocalAws.Require(Endpoint);
        var client = Dynamo();
        var store = new DynamoOrderStore(client, await NewTableAsync(client));
        var now = DateTimeOffset.UtcNow;
        await store.TryCreateAsync(new SubmissionRecord("S900", "BH1042", "f", now),
            new OrderRecord("BH1042", "C2207", "S900", [new PricedLine("LAMP01", 1, 24.50m)], 1.72m, 5m, 31.22m, "USD",
                new DeliveryAddress("14 Orchard Row", "Columbus", "OH", "43215-1204", "US"), "PA311", "Received", now, now, 1), default);

        var reservation = new ReservationRecord("R501", now.AddMinutes(30));
        Assert.True(await store.TryUpdateStatusAsync("BH1042", 1, "StockReserved", reservation, now, default));
        Assert.False(await store.TryUpdateStatusAsync("BH1042", 1, "StockUnavailable", null, now, default)); // stale

        var saved = await store.GetOrderAsync("BH1042", default);
        Assert.Equal("StockReserved", saved!.Status);
        Assert.Equal(2, saved.Revision);
        Assert.Equal("R501", saved.Reservation!.ReservationId);
    }

    [SkippableFact]
    public async Task Work_queue_sends_a_message_that_points_at_the_order()
    {
        LocalAws.Require(Endpoint);
        var sqs = new AmazonSQSClient(Creds, new AmazonSQSConfig { ServiceURL = Endpoint, AuthenticationRegion = "us-east-2" });
        var url = (await sqs.CreateQueueAsync("reserve-stock-" + Guid.NewGuid().ToString("N")[..6])).QueueUrl;

        await new SqsWorkQueue(sqs, url).SendReserveStockAsync(ReserveStockMessage.For("BH1042", DateTimeOffset.UtcNow), default);

        var received = await sqs.ReceiveMessageAsync(url);
        var body = Assert.Single(received.Messages).Body;
        Assert.Contains("\"orderId\":\"BH1042\"", body);
        Assert.DoesNotContain("Orchard", body); // no address in the message
    }
}
