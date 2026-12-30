using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.StepFunctions;
using Amazon.StepFunctions.Model;
using BrightHome.Orders;
using BrightHome.Workflow.Local;
using static BrightHome.OrderFunctions.Tests.AwsIntegrationTests;

namespace BrightHome.OrderFunctions.Tests;

/// <summary>
/// The Chapter 9 AWS SDK code, run against moto (see AwsIntegrationTests). moto runs no
/// Lambda functions and does not execute the state machine's tasks: these tests check
/// BrightHome's calls and how it reads the answers, not Step Functions itself.
/// </summary>
public class WorkflowAwsTests
{
    private static readonly DateTimeOffset Now = new(2026, 10, 13, 14, 2, 15, TimeSpan.Zero);

    private static OrderRecord Order(string status = "ShipmentRequested") => new("BH1042", "C2207", "S900",
        [new PricedLine("LAMP01", 1, 24.50m)], 1.72m, 5.00m, 31.22m, "USD",
        new DeliveryAddress("14 Orchard Row", "Columbus", "OH", "43215-1204", "US"), "PA311", status, Now, Now, 4,
        new ReservationRecord("R501", Now.AddMinutes(30)), "P700");

    [SkippableFact]
    public async Task Shipped_writes_both_events_and_the_evidence_in_one_transaction()
    {
        LocalAws.Require(AwsIntegrationTests.Endpoint);
        var client = Dynamo();
        var store = new DynamoOrderStore(client, await NewTableAsync(client));
        var order = Order();
        await store.TryCreateAsync(new SubmissionRecord("S900", "BH1042", "f", Now), order, OrderEvents.For("E100", "OrderReceived", order, Now), default);

        var shipped = order with { Status = "Shipped", Revision = 5 };
        Assert.True(await store.TryTransitionAsync("BH1042", 4, "Shipped", new OrderChanges(ShipmentId: "SH800", TrackingNumber: "TRK-55102"),
            [OrderEvents.For("E104", "OrderShipped", shipped, Now), OrderEvents.For("E105", "SaleConfirmed", shipped, Now)], Now, default));

        var read = (await store.GetOrderAsync("BH1042", default))!;
        Assert.Equal(("Shipped", 5, "SH800", "TRK-55102", "P700"), (read.Status, read.Revision, read.ShipmentId, read.TrackingNumber, read.PaymentCaptureId));
        var pending = await store.GetPendingAsync(Now.AddMinutes(1), 10, default);
        Assert.Equal(["E100", "E104", "E105"], pending.Select(p => p.EventId).Order());
    }

    [SkippableFact]
    public async Task A_dispatch_notice_is_recorded_once_and_tokens_and_operations_read_back()
    {
        LocalAws.Require(AwsIntegrationTests.Endpoint);
        var client = Dynamo();
        var records = new DynamoWorkflowRecords(client, await NewTableAsync(client));
        var notice = new DispatchNotice("BH1042-SHIP-1", "BH1042", "SH800", "TRK-55102", Now);

        Assert.True(await records.TryRecordDispatchNoticeAsync(notice, default));
        Assert.False(await records.TryRecordDispatchNoticeAsync(notice with { ShipmentId = "SH999" }, default));
        Assert.Equal("SH800", (await records.GetDispatchNoticeAsync("BH1042-SHIP-1", default))!.ShipmentId);

        await records.SaveTaskTokenAsync("BH1042-SHIP-1", "token-abc", default);
        Assert.Equal("token-abc", await records.GetTaskTokenAsync("BH1042-SHIP-1", default));

        await records.SaveOperationAsync(new OperationRecord("BH1042-REFUND-1", "Refund", "BH1042", "Requested", null, Now), default);
        await records.SaveOperationAsync(new OperationRecord("BH1042-REFUND-1", "Refund", "BH1042", "Confirmed", "BH1042-REFUND-1", Now), default);
        Assert.Equal("Confirmed", (await records.GetOperationAsync("BH1042-REFUND-1", default))!.State);
    }

    [SkippableFact]
    public async Task Payment_simulator_honors_the_key_and_the_lost_reply_can_be_found_by_lookup()
    {
        LocalAws.Require(AwsIntegrationTests.Endpoint);
        var client = Dynamo();
        var payments = new DynamoPaymentSimulator(client, await NewTableAsync(client), "lose-capture-reply-once");
        var capture = new CaptureRequest("BH1042-PAYMENT-1", "PA311", 3122, "USD");

        await Assert.ThrowsAsync<PaymentTimeoutException>(() => payments.CaptureAsync(capture, default));
        var found = await payments.LookupAsync("BH1042-PAYMENT-1", default);
        var again = await payments.CaptureAsync(capture, default);

        Assert.Equal((PaymentOutcome.Captured, "P700"), (found.Outcome, found.CaptureId));
        Assert.Equal("P700", again.CaptureId); // the same key returns the first capture
        Assert.Equal(PaymentOutcome.NotFound, (await payments.LookupAsync("BH1043-PAYMENT-1", default)).Outcome);
        var noFault = new DynamoPaymentSimulator(client, await NewTableAsync(client), fault: null);
        Assert.Equal(PaymentOutcome.Declined, (await noFault.CaptureAsync(capture with { IdempotencyKey = "BH1044-PAYMENT-1", AuthorizationId = "PAX12" }, default)).Outcome);
    }

    [SkippableFact]
    public async Task Warehouse_simulator_ships_a_live_reservation_and_refuses_an_expired_one()
    {
        LocalAws.Require(AwsIntegrationTests.Endpoint);
        var client = Dynamo();
        var table = await NewTableAsync(client);
        await client.PutItemAsync(new PutItemRequest { TableName = table, Item = new() { ["pk"] = new("WAREHOUSE#STOCK#WH778"), ["available"] = new AttributeValue { N = "2" } } });
        var clock = new MovableClock();
        var warehouse = new DynamoWarehouseSimulator(client, table, clock);
        var r = await warehouse.ReserveAsync(new ReservationRequest("BH1042-RESERVE-1", [new WarehouseLine("WH778", 1)], 30), default);

        var accepted = await warehouse.RequestShipmentAsync(new ShipmentRequest("BH1042-SHIP-1", r.ReservationId!, "BH1042"), default);
        clock.Now = clock.Now.AddMinutes(31);
        var repeat = await warehouse.RequestShipmentAsync(new ShipmentRequest("BH1042-SHIP-1", r.ReservationId!, "BH1042"), default);
        var expired = await warehouse.RequestShipmentAsync(new ShipmentRequest("BH1042-SHIP-2", r.ReservationId!, "BH1042"), default);

        Assert.Equal(ShipmentOutcome.Accepted, accepted.Outcome);
        Assert.Equal(ShipmentOutcome.Accepted, repeat.Outcome); // the same instruction, the same answer
        Assert.Equal(ShipmentOutcome.ReservationExpired, expired.Outcome);
        await warehouse.ReleaseAsync("BH1042-RELEASE-1", r.ReservationId!, default);
        await warehouse.ReleaseAsync("BH1042-RELEASE-1", r.ReservationId!, default); // twice is harmless
    }

    [SkippableFact]
    public async Task Coordinator_starts_by_name_and_reports_a_stopped_execution_as_needing_recovery()
    {
        LocalAws.Require(AwsIntegrationTests.Endpoint);
        var sfn = new AmazonStepFunctionsClient(Creds, new AmazonStepFunctionsConfig { ServiceURL = AwsIntegrationTests.Endpoint, AuthenticationRegion = "us-east-2" });
        var machine = await sfn.CreateStateMachineAsync(new CreateStateMachineRequest
        {
            Name = "OrderProcess-" + Guid.NewGuid().ToString("N")[..8],
            Definition = """{"StartAt":"W","States":{"W":{"Type":"Wait","Seconds":3600,"End":true}}}""",
            RoleArn = "arn:aws:iam::123456789012:role/brighthome-order-process",
        });
        var gateway = new StepFunctionsGateway(sfn, machine.StateMachineArn);

        Assert.Equal(StartResult.Started, await gateway.StartAsync("order-BH1042", """{"orderId":"BH1042","eventId":"E100","attempt":1}""", default));
        Assert.Equal(StartResult.Started, await gateway.StartAsync("order-BH1042", """{"orderId":"BH1042","eventId":"E100","attempt":1}""", default)); // same name and input: the running execution
        Assert.Equal(StartResult.NameInUse, await gateway.StartAsync("order-BH1042", """{"orderId":"BH1042","eventId":"E999","attempt":1}""", default));
        Assert.Equal("RUNNING", await gateway.GetStatusAsync("order-BH1042", default));

        await sfn.StopExecutionAsync(new StopExecutionRequest { ExecutionArn = gateway.ExecutionArn("order-BH1042") });
        Assert.Equal("ABORTED", await gateway.GetStatusAsync("order-BH1042", default));
        Assert.Null(await gateway.GetStatusAsync("order-BH9999", default));
    }

    [SkippableFact]
    public async Task A_final_operation_state_is_never_overwritten_even_by_concurrent_writers()
    {
        LocalAws.Require(AwsIntegrationTests.Endpoint);
        var client = Dynamo();
        var records = new DynamoWorkflowRecords(client, await NewTableAsync(client));
        OperationRecord Op(string state) => new("BH1042-REFUND-1", "Refund", "BH1042", state, state == "Confirmed" ? "BH1042-REFUND-1" : null, Now);

        Assert.True(await records.SaveOperationAsync(Op("Requested"), default));
        Assert.True(await records.SaveOperationAsync(Op("Confirmed"), default));
        // Slower copies of the same task try to write older states, all at once.
        var late = await Task.WhenAll(Enumerable.Range(0, 8).Select(i => records.SaveOperationAsync(Op(i % 2 == 0 ? "Unknown" : "Requested"), default)));

        Assert.All(late, saved => Assert.False(saved));
        Assert.Equal("Confirmed", (await records.GetOperationAsync("BH1042-REFUND-1", default))!.State);
    }

    [SkippableFact]
    public async Task Concurrent_copies_of_a_notice_record_it_once_and_applied_is_marked_separately()
    {
        LocalAws.Require(AwsIntegrationTests.Endpoint);
        var client = Dynamo();
        var records = new DynamoWorkflowRecords(client, await NewTableAsync(client));
        var notice = new DispatchNotice("BH1042-SHIP-1", "BH1042", "SH800", "TRK-55102", Now);

        var firsts = await Task.WhenAll(Enumerable.Range(0, 6).Select(_ => records.TryRecordDispatchNoticeAsync(notice, default)));
        Assert.Single(firsts, recorded => recorded);
        Assert.Null((await records.GetDispatchNoticeAsync("BH1042-SHIP-1", default))!.AppliedAt); // recorded, not yet applied

        await records.MarkDispatchNoticeAppliedAsync("BH1042-SHIP-1", Now.AddSeconds(1), default);
        await records.MarkDispatchNoticeAppliedAsync("BH1042-SHIP-1", Now.AddSeconds(9), default); // keeps the first time
        Assert.Equal(Now.AddSeconds(1), (await records.GetDispatchNoticeAsync("BH1042-SHIP-1", default))!.AppliedAt);
    }

    [SkippableFact]
    public async Task An_accepted_shipment_attempt_is_recorded_once_and_reads_back()
    {
        LocalAws.Require(AwsIntegrationTests.Endpoint);
        var client = Dynamo();
        var records = new DynamoWorkflowRecords(client, await NewTableAsync(client));

        await records.SaveAcceptedShipmentAsync(new AcceptedShipment("BH1042-SHIP-1", "BH1042", "R501", Now), default);
        await records.SaveAcceptedShipmentAsync(new AcceptedShipment("BH1042-SHIP-1", "BH1042", "R999", Now.AddHours(1)), default); // keeps the first

        Assert.Equal(new AcceptedShipment("BH1042-SHIP-1", "BH1042", "R501", Now), await records.GetAcceptedShipmentAsync("BH1042-SHIP-1", default));
        Assert.Null(await records.GetAcceptedShipmentAsync("BH1042-SHIP-2", default));
    }
}
