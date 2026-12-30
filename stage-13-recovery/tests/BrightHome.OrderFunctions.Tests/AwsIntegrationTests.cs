using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.EventBridge;
using Amazon.EventBridge.Model;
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
            AttributeDefinitions =
            [
                new AttributeDefinition("pk", ScalarAttributeType.S),
                new AttributeDefinition("gsi1pk", ScalarAttributeType.S),
                new AttributeDefinition("gsi1sk", ScalarAttributeType.S),
                new AttributeDefinition("gsi2pk", ScalarAttributeType.S),
                new AttributeDefinition("gsi2sk", ScalarAttributeType.S),
            ],
            GlobalSecondaryIndexes =
            [
                new GlobalSecondaryIndex
                {
                    IndexName = DynamoOrderStore.PendingIndex,
                    KeySchema = [new KeySchemaElement("gsi1pk", KeyType.HASH), new KeySchemaElement("gsi1sk", KeyType.RANGE)],
                    Projection = new Projection { ProjectionType = ProjectionType.ALL },
                },
                new GlobalSecondaryIndex
                {
                    IndexName = DynamoOrderStore.ReceivedIndex,
                    KeySchema = [new KeySchemaElement("gsi2pk", KeyType.HASH), new KeySchemaElement("gsi2sk", KeyType.RANGE)],
                    Projection = new Projection { ProjectionType = ProjectionType.KEYS_ONLY },
                },
            ],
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

    private static OrderRecord Mara(DateTimeOffset now) =>
        new("BH1042", "C2207", "S900", [new PricedLine("LAMP01", 1, 24.50m)], 1.72m, 5m, 31.22m, "USD",
            new DeliveryAddress("14 Orchard Row", "Columbus", "OH", "43215-1204", "US"), "PA311", "Received", now, now, 1);

    [SkippableFact]
    public async Task Order_submission_and_outbox_are_written_together_or_not_at_all()
    {
        LocalAws.Require(Endpoint);
        var client = Dynamo();
        var store = new DynamoOrderStore(client, await NewTableAsync(client));
        var now = DateTimeOffset.UtcNow;
        var e100 = OrderEvents.For("E100", "OrderReceived", Mara(now), now);

        Assert.Equal(1, await store.NextEventNumberAsync(default));
        Assert.Equal(CreateResult.Created, await store.TryCreateAsync(new SubmissionRecord("S900", "BH1042", "f", now), Mara(now), e100, default));
        // A repeat of S900 must write neither a new order nor a new outbox item.
        Assert.Equal(CreateResult.SubmissionAlreadyExists, await store.TryCreateAsync(new SubmissionRecord("S900", "BH1043", "f", now),
            Mara(now) with { OrderId = "BH1043" }, e100 with { EventId = "E101", OrderId = "BH1043" }, default));
        Assert.Contains("\"total\":\"31.22\"", (await store.GetPendingAsync(now.AddMinutes(1), 10, default))[0].Detail);

        var pending = await store.GetPendingAsync(now.AddMinutes(1), 10, default);
        Assert.Equal("E100", Assert.Single(pending).EventId);
        Assert.Equal("BH1042", pending[0].OrderId);
    }

    [SkippableFact]
    public async Task Marking_sent_happens_once_and_removes_the_item_from_the_pending_index()
    {
        LocalAws.Require(Endpoint);
        var client = Dynamo();
        var store = new DynamoOrderStore(client, await NewTableAsync(client));
        var now = DateTimeOffset.UtcNow;
        await store.TryCreateAsync(new SubmissionRecord("S900", "BH1042", "f", now), Mara(now),
            OrderEvents.For("E100", "OrderReceived", Mara(now), now), default);

        Assert.True(await store.TryMarkSentAsync("E100", now, default));
        Assert.False(await store.TryMarkSentAsync("E100", now, default));
        Assert.Empty(await store.GetPendingAsync(now.AddMinutes(1), 10, default));
    }

    [SkippableFact]
    public async Task Pending_query_respects_the_cutoff()
    {
        LocalAws.Require(Endpoint);
        var client = Dynamo();
        var store = new DynamoOrderStore(client, await NewTableAsync(client));
        var now = DateTimeOffset.UtcNow;
        await store.TryCreateAsync(new SubmissionRecord("S900", "BH1042", "f", now), Mara(now),
            OrderEvents.For("E100", "OrderReceived", Mara(now), now), default);
        Assert.Empty(await store.GetPendingAsync(now.AddMinutes(-5), 10, default)); // too fresh for the sweep
    }

    [SkippableFact]
    public async Task Transition_writes_the_change_and_its_event_only_at_the_expected_revision()
    {
        LocalAws.Require(Endpoint);
        var client = Dynamo();
        var store = new DynamoOrderStore(client, await NewTableAsync(client));
        var now = DateTimeOffset.UtcNow;
        await store.TryCreateAsync(new SubmissionRecord("S900", "BH1042", "f", now), Mara(now),
            OrderEvents.For("E100", "OrderReceived", Mara(now), now), default);

        var reserved = Mara(now) with { Status = "StockReserved", Revision = 2 };
        Assert.True(await store.TryTransitionAsync("BH1042", 1, "StockReserved", new OrderChanges(new ReservationRecord("R501", now.AddMinutes(30))),
            [OrderEvents.For("E101", "StockReserved", reserved, now)], now, default));
        // A stale change must write neither the status nor its event.
        Assert.False(await store.TryTransitionAsync("BH1042", 1, "StockUnavailable", new OrderChanges(),
            [OrderEvents.For("E102", "StockUnavailable", reserved, now)], now, default));
        Assert.Equal("R501", (await store.GetOrderAsync("BH1042", default))!.Reservation!.ReservationId);
        var pending = await store.GetPendingAsync(now.AddMinutes(1), 10, default);
        Assert.Equal(["E100", "E101"], pending.Select(p => p.EventId).Order());
    }

    [SkippableFact]
    public async Task EventBridge_publisher_reports_each_entry_as_accepted()
    {
        LocalAws.Require(Endpoint);
        var events = new AmazonEventBridgeClient(Creds, new AmazonEventBridgeConfig { ServiceURL = Endpoint, AuthenticationRegion = "us-east-2" });
        var bus = "brighthome-orders-" + Guid.NewGuid().ToString("N")[..6];
        await events.CreateEventBusAsync(new CreateEventBusRequest { Name = bus });
        var now = DateTimeOffset.UtcNow;
        var batch = new[] { OrderEvents.For("E100", "OrderReceived", Mara(now), now), OrderEvents.For("E101", "OrderReceived", Mara(now) with { OrderId = "BH1043" }, now) };

        var accepted = await new EventBridgePublisher(events, bus).PublishAsync(batch, default);

        Assert.Equal([true, true], accepted);
    }

    [SkippableFact]
    public async Task Reporting_counts_an_event_once_and_adds_all_its_counters_together()
    {
        LocalAws.Require(Endpoint);
        var client = Dynamo();
        var table = await NewTableAsync(client);
        var reporting = new DynamoReportingStore(client, table, TimeProvider.System);
        var increments = new Dictionary<string, int> { ["ORDERS#2026-10-13T14"] = 1, ["UNITS#LAMP01#2026-10-13T14"] = 1 };

        Assert.True(await reporting.TryCountOnceAsync("E100", increments, default));
        Assert.False(await reporting.TryCountOnceAsync("E100", increments, default));

        var units = await client.GetItemAsync(table, new Dictionary<string, AttributeValue> { ["pk"] = new() { S = "UNITS#LAMP01#2026-10-13T14" } });
        Assert.Equal("1", units.Item["count"].N);
    }

    [SkippableFact]
    public async Task Notification_log_only_ever_raises_the_revision()
    {
        LocalAws.Require(Endpoint);
        var client = Dynamo();
        var log = new DynamoNotificationLog(client, await NewTableAsync(client), TimeProvider.System);
        await log.RecordAsync("BH1042", 5, "E104", default);
        await log.RecordAsync("BH1042", 1, "E100", default); // late, older news
        Assert.Equal(5, await log.GetLastRevisionAsync("BH1042", default));
    }

}
