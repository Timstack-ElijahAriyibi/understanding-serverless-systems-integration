using Amazon.DynamoDBv2.Model;
using Amazon.SQS;
using Amazon.SQS.Model;
using BrightHome.Orders;
using BrightHome.Workflow.Local;
using static BrightHome.OrderFunctions.Tests.AwsIntegrationTests;

namespace BrightHome.OrderFunctions.Tests;

/// <summary>The Chapter 13 additions, run against moto (see AwsIntegrationTests). moto is not AWS.</summary>
public class RecoveryAwsTests
{
    private static readonly DateTimeOffset Now = new(2026, 10, 13, 14, 2, 15, TimeSpan.Zero);

    private static OrderRecord Order(string id, DateTimeOffset created) => new(id, "C2207", "S" + id, [new PricedLine("LAMP01", 1, 24.50m)], 1.72m, 5.00m, 31.22m, "USD",
        new DeliveryAddress("14 Orchard Row", "Columbus", "OH", "43215-1204", "US"), "PA311", "Received", created, created, 1);

    [SkippableFact]
    public async Task Only_orders_still_Received_and_old_enough_are_in_the_received_index()
    {
        LocalAws.Require(AwsIntegrationTests.Endpoint);
        var client = Dynamo();
        var store = new DynamoOrderStore(client, await NewTableAsync(client));
        foreach (var (id, created) in new[] { ("BH1042", Now), ("BH1043", Now), ("BH1044", Now.AddMinutes(9)) })
            await store.TryCreateAsync(new SubmissionRecord("S" + id, id, "f", created), Order(id, created), OrderEvents.For("E" + id[2..], "OrderReceived", Order(id, created), created), default);
        // BH1043 moves on, so it leaves the index.
        Assert.True(await store.TryTransitionAsync("BH1043", 1, "StockReserved", new OrderChanges(new ReservationRecord("R502", Now.AddMinutes(30))), [], Now, default));

        var stuck = await store.StillReceivedSinceAsync(Now.AddMinutes(1), default);
        Assert.Equal(["BH1042"], stuck);
    }

    [SkippableFact]
    public async Task Duplicate_protection_records_carry_an_expiry_for_the_tables_TTL()
    {
        LocalAws.Require(AwsIntegrationTests.Endpoint);
        var client = Dynamo();
        var table = await NewTableAsync(client);
        var clock = new MovableClock();
        await new DynamoReportingStore(client, table, clock).TryCountOnceAsync("E100", new Dictionary<string, int> { ["ORDERS#2026-10-13T14"] = 1 }, default);
        await new DynamoNotificationLog(client, table, clock).RecordAsync("BH1042", 1, "E100", default);

        long Expiry(string pk) => long.Parse(client.GetItemAsync(new GetItemRequest { TableName = table, Key = new() { ["pk"] = new(pk) } }).Result.Item["expiresAt"].N);
        Assert.Equal(clock.Now.AddDays(30).ToUnixTimeSeconds(), Expiry("SEEN#E100"));
        Assert.Equal(clock.Now.AddDays(60).ToUnixTimeSeconds(), Expiry("NOTIFIED#BH1042"));
    }

    [SkippableFact]
    public async Task The_warehouse_ledger_shows_what_is_still_held()
    {
        LocalAws.Require(AwsIntegrationTests.Endpoint);
        var client = Dynamo();
        var table = await NewTableAsync(client);
        await client.PutItemAsync(new PutItemRequest { TableName = table, Item = new() { ["pk"] = new("WAREHOUSE#STOCK#WH778"), ["available"] = new AttributeValue { N = "5" } } });
        var warehouse = new DynamoWarehouseSimulator(client, table, new MovableClock());
        var shipped = await warehouse.ReserveAsync(new ReservationRequest("BH1042-RESERVE-1", [new WarehouseLine("WH778", 1)], 30), default);
        var released = await warehouse.ReserveAsync(new ReservationRequest("BH1043-RESERVE-1", [new WarehouseLine("WH778", 1)], 30), default);
        await warehouse.ReserveAsync(new ReservationRequest("BH1044-RESERVE-1", [new WarehouseLine("WH778", 1)], 30), default);
        await warehouse.RequestShipmentAsync(new ShipmentRequest("BH1042-SHIP-1", shipped.ReservationId!, "BH1042"), default);
        await warehouse.ReleaseAsync("BH1043-RELEASE-1", released.ReservationId!, default);

        var ledger = (await warehouse.ListAsync(default)).OrderBy(r => r.ExternalReference).ToList();
        Assert.Equal([(true, false), (false, true), (false, false)], ledger.Select(r => (r.Shipped, r.Released)));
    }

    [SkippableFact]
    public async Task Redrive_moves_back_only_what_still_needs_doing()
    {
        LocalAws.Require(AwsIntegrationTests.Endpoint);
        var sqs = new AmazonSQSClient(Creds, new AmazonSQSConfig { ServiceURL = AwsIntegrationTests.Endpoint, AuthenticationRegion = "us-east-2" });
        var source = (await sqs.CreateQueueAsync("coordinator-" + Guid.NewGuid().ToString("N")[..6])).QueueUrl;
        var dlq = (await sqs.CreateQueueAsync("coordinator-dlq-" + Guid.NewGuid().ToString("N")[..6])).QueueUrl;
        var store = new InMemoryOrderStore();
        var clock = new MovableClock();
        var service = new OrderService(store, clock);
        foreach (var key in new[] { "S900", "S901" })
            await service.ReceiveAsync($$"""{ "submissionKey": "{{key}}", "customerId": "C2207", "items": [ { "productCode": "LAMP01", "quantity": 1 } ], "deliveryAddress": { "line1": "14 Orchard Row", "city": "Columbus", "state": "OH", "zipCode": "43215-1204", "country": "US" }, "paymentAuthorization": "PA311", "currency": "USD" }""", "C2207", "https://x/");
        var bh1042 = (await store.GetOrderAsync("BH1042", default))!;
        await store.TryTransitionAsync("BH1042", 1, "StockReserved", new OrderChanges(new ReservationRecord("R501", clock.Now.AddMinutes(30))), [], clock.Now, default);
        string Envelope(string id, string eventId) => $$$"""{"version":"0","id":"x","detail-type":"OrderReceived","source":"brighthome.orders","time":"2026-10-13T14:02:15Z","detail":{"eventId":"{{{eventId}}}","schemaVersion":"1","orderId":"{{{id}}}","orderRevision":1,"customerId":"C2207","items":[{"productCode":"LAMP01","quantity":1}],"total":"31.22","currency":"USD"}}""";
        await sqs.SendMessageAsync(dlq, Envelope("BH1042", "E100"));
        await sqs.SendMessageAsync(dlq, Envelope("BH1043", "E101"));

        var decisions = await new CoordinatorRedrive(new SqsDeadLetterQueue(sqs, dlq, source), store).RunAsync(10, dryRun: false);

        Assert.Equal(2, decisions.Count);
        var moved = await sqs.ReceiveMessageAsync(new ReceiveMessageRequest { QueueUrl = source, MaxNumberOfMessages = 10 });
        Assert.Contains("\"orderId\":\"BH1043\"", Assert.Single(moved.Messages).Body);
        _ = bh1042;
    }

    [SkippableFact]
    public async Task The_stranded_order_query_reads_every_page_not_just_the_first_hundred()
    {
        LocalAws.Require(AwsIntegrationTests.Endpoint);
        var client = Dynamo();
        var store = new DynamoOrderStore(client, await NewTableAsync(client));
        var ids = Enumerable.Range(0, 230).Select(i => $"BH{5000 + i}").ToList();
        foreach (var id in ids)
            await store.TryCreateAsync(new SubmissionRecord("S" + id, id, "f", Now), Order(id, Now), OrderEvents.For("E" + id[2..], "OrderReceived", Order(id, Now), Now), default);

        var stuck = await store.StillReceivedSinceAsync(Now.AddMinutes(1), default);

        Assert.Equal(ids.Order(), stuck.Order());
    }
}
