using System.Text.Json;
using BrightHome.Orders;
using BrightHome.Workflow.Local;

namespace BrightHome.OrderFunctions.Tests;

/// <summary>
/// Chapter 14's test matrix, as tests. Each test is named for a business behavior and checks
/// the business outcome, not which methods ran. They use the in-memory stand-ins and the
/// local state machine runner, so they need no AWS account. (The matrix's "Finance is
/// unavailable" row needs the Finance adapter from Chapter 10, which the companion project
/// does not yet include.)
/// </summary>
public class TestMatrixTests
{
    private const string MarasOrder = """
    { "submissionKey": "S900", "customerId": "C2207",
      "items": [ { "productCode": "LAMP01", "quantity": 1 } ],
      "deliveryAddress": { "line1": "14 Orchard Row", "city": "Columbus", "state": "OH", "zipCode": "43215-1204", "country": "US" },
      "paymentAuthorization": "PA311", "currency": "USD" }
    """;

    [Fact]
    public async Task Submitting_the_same_order_twice_creates_one_order()
    {
        var store = new InMemoryOrderStore();
        var service = new OrderService(store, new MovableClock());

        var first = await service.ReceiveAsync(MarasOrder, "C2207", "https://example/orders/");
        var second = await service.ReceiveAsync(MarasOrder, "C2207", "https://example/orders/");

        Assert.Equal(202, first.StatusCode);
        Assert.Equal(first.Body, second.Body); // the same answer, naming BH1042
        Assert.Equal(1, store.OrderCount);     // and only one order exists
    }

    [Fact]
    public async Task Two_identical_submissions_at_the_same_moment_create_one_order()
    {
        var store = new InMemoryOrderStore();
        var service = new OrderService(store, new MovableClock());
        var gate = new TaskCompletionSource();
        store.AfterNumberTaken = () => gate.Task; // both requests take a number, then wait

        var a = service.ReceiveAsync(MarasOrder, "C2207", "https://example/orders/");
        var b = service.ReceiveAsync(MarasOrder, "C2207", "https://example/orders/");
        gate.SetResult();
        await Task.WhenAll(a, b);

        Assert.Equal(1, store.OrderCount);
    }

    [Fact]
    public async Task A_dispatcher_crash_after_publishing_causes_no_double_count()
    {
        var clock = new MovableClock();
        var store = new InMemoryOrderStore();
        var bus = new InMemoryEventBus();
        var reportingQueue = bus.AddRule("reporting", _ => true);
        var reporting = new InMemoryReporting();
        await new OrderService(store, clock).ReceiveAsync(MarasOrder, "C2207", "https://example/orders/");

        // Inject the failure: publish E100, then crash before marking it Sent.
        var crashing = new Dispatcher(store, bus, clock) { AfterPublish = _ => throw new InvalidOperationException("crash") };
        await crashing.DispatchAsync(store.PendingNow());
        // The sweep publishes E100 again, with the same identity.
        clock.Now = clock.Now.AddMinutes(6);
        await new OutboxSweep(store, new Dispatcher(store, bus, clock), clock).RunAsync();

        var worker = new ReportingWorker(reporting, clock);
        foreach (var message in reportingQueue) await worker.ProcessAsync(message);

        var hour = "ORDERS#2026-10-13T14";        // 10:00 to 11:00 in Columbus, in UTC
        Assert.Equal(2, reportingQueue.Count);     // delivered twice
        Assert.Equal(1, reporting.Counters[hour]); // counted once
    }

    [Fact]
    public async Task A_repeated_reservation_request_reserves_one_lamp()
    {
        var w = await Workflow.WithMarasOrderAsync();
        w.Warehouse.UnavailableFor = 0;
        var input = new OrderTaskInput("BH1042");

        var first = await w.Tasks.ReserveStockAsync(input);
        var again = await w.Tasks.ReserveStockAsync(input); // as after a crash and a retry

        Assert.Equal(first.ReservationId, again.ReservationId);
        Assert.Equal(139, w.Warehouse.Available("WH778"));
    }

    [Fact]
    public async Task A_lost_payment_reply_is_resolved_without_a_second_charge()
    {
        var w = await Workflow.WithMarasOrderAsync();
        w.Payments.LoseNextReply = true;

        await w.StartAsync();

        Assert.Equal("ShipmentRequested", (await w.OrderAsync()).Status);
        Assert.Equal(1, w.Payments.MoneyTaken);
    }

    [Fact]
    public async Task An_older_event_does_not_overwrite_newer_information()
    {
        var log = new InMemoryNotificationLog();
        var email = new InMemoryEmail();
        var notifier = new CustomerNotifier(new InMemoryCustomers(), email, log);
        await log.RecordAsync("BH1042", 5, "E104", default); // the customer has already been told the lamp shipped (revision 5)

        var outcome = await notifier.ProcessAsync(Envelope("OrderReceived", revision: 1));

        Assert.Equal(WorkOutcome.AlreadyDone, outcome);
        Assert.Empty(email.Sent);
    }

    [Theory]
    [InlineData("early")]
    [InlineData("twice")]
    [InlineData("late")]
    public async Task A_dispatch_notice_early_late_or_twice_leaves_the_order_consistent(string when)
    {
        var w = await Workflow.WithMarasOrderAsync();
        if (when == "early")
            w.Sfn.BeforeState = (state, _) => { if (state == "WaitForDispatch") w.Tasks.HandleDispatchNoticeAsync(w.Notice()).GetAwaiter().GetResult(); };
        await w.StartAsync();
        if (when == "late")
        {
            w.Clock.Now = w.Clock.Now.AddHours(48);
            await w.Sfn.TimeOutAsync("order-BH1042");
        }
        var outcome = await w.Tasks.HandleDispatchNoticeAsync(w.Notice());
        var second = await w.Tasks.HandleDispatchNoticeAsync(w.Notice());

        var order = await w.OrderAsync();
        Assert.Equal(when == "late" ? "OnHold" : "Shipped", order.Status);
        Assert.Equal(NoticeOutcome.Duplicate, second);
        Assert.NotNull(await w.Records.GetDispatchNoticeAsync("BH1042-SHIP-1", default)); // the evidence is kept
        if (when == "late") Assert.Equal(NoticeOutcome.RecordedTaskClosed, outcome);
    }

    [Fact]
    public async Task A_repeat_of_a_notice_recorded_but_never_applied_resumes_the_workflow()
    {
        var w = await Workflow.WithMarasOrderAsync();
        await w.StartAsync();
        await w.Records.TryRecordDispatchNoticeAsync(w.Notice(), default); // the adapter stopped here
        Assert.Equal("ShipmentRequested", (await w.OrderAsync()).Status);

        var repeat = await w.Tasks.HandleDispatchNoticeAsync(w.Notice());

        Assert.Equal(NoticeOutcome.ResumedOnRepeat, repeat);
        Assert.Equal("Shipped", (await w.OrderAsync()).Status);
    }

    [Fact]
    public async Task A_lost_SendTaskSuccess_reply_leaves_the_notice_unapplied_until_a_repeat_confirms_it_from_the_order()
    {
        var w = await Workflow.WithMarasOrderAsync();
        await w.StartAsync();
        w.Sfn.LoseNextCallbackReply = true; // Step Functions applies the result; the reply is lost

        await Assert.ThrowsAsync<TimeoutException>(() => w.Tasks.HandleDispatchNoticeAsync(w.Notice()));
        Assert.Equal("Shipped", (await w.OrderAsync()).Status);
        Assert.Null((await w.Records.GetDispatchNoticeAsync("BH1042-SHIP-1", default))!.AppliedAt); // recorded, not known to be applied

        var repeat = await w.Tasks.HandleDispatchNoticeAsync(w.Notice());

        Assert.Equal(NoticeOutcome.Duplicate, repeat);
        Assert.NotNull((await w.Records.GetDispatchNoticeAsync("BH1042-SHIP-1", default))!.AppliedAt);
        Assert.Equal(5, (await w.OrderAsync()).Revision); // shipped once
    }

    [Theory]
    [InlineData("BH1043-SHIP-1", "BH1042")] // a shipment key that belongs to another order
    [InlineData("BH1042-SHIP-1", "BH1099")] // an order BrightHome does not know
    [InlineData("BH1042-SHIP-2", "BH1042")] // the right order, but an attempt the warehouse never accepted
    [InlineData("BH1042-SHIP-1X", "BH1042")] // the right prefix, but not a shipment attempt at all
    public async Task A_notice_that_does_not_correlate_with_its_order_is_rejected_and_not_recorded(string shipmentKey, string orderId)
    {
        var w = await Workflow.WithMarasOrderAsync();
        await w.StartAsync();

        await Assert.ThrowsAsync<PermanentWorkException>(() =>
            w.Tasks.HandleDispatchNoticeAsync(w.Notice() with { ShipmentKey = shipmentKey, OrderId = orderId }));

        Assert.Null(await w.Records.GetDispatchNoticeAsync(shipmentKey, default));
        Assert.Equal("ShipmentRequested", (await w.OrderAsync()).Status);
    }

    [Fact]
    public async Task A_notice_for_the_accepted_attempt_is_applied_and_the_acceptance_is_the_evidence()
    {
        var w = await Workflow.WithMarasOrderAsync();
        await w.StartAsync();

        var accepted = await w.Records.GetAcceptedShipmentAsync("BH1042-SHIP-1", default);
        var outcome = await w.Tasks.HandleDispatchNoticeAsync(w.Notice());

        Assert.Equal(("BH1042", "R501"), (accepted!.OrderId, accepted.ReservationId)); // recorded by RequestShipment
        Assert.Equal(NoticeOutcome.Resumed, outcome);
        Assert.Equal("Shipped", (await w.OrderAsync()).Status);
    }

    [Fact]
    public async Task An_acceptance_recorded_for_another_order_does_not_validate_this_order()
    {
        var w = await Workflow.WithMarasOrderAsync();
        await w.StartAsync();
        await w.Records.SaveAcceptedShipmentAsync(new AcceptedShipment("BH1042-SHIP-9", "BH1043", "R777", w.Clock.Now), default);

        await Assert.ThrowsAsync<PermanentWorkException>(() =>
            w.Tasks.HandleDispatchNoticeAsync(w.Notice() with { ShipmentKey = "BH1042-SHIP-9" }));
        Assert.Equal("ShipmentRequested", (await w.OrderAsync()).Status);
    }

    [Fact]
    public async Task A_notice_before_any_shipment_was_requested_is_rejected()
    {
        var w = await Workflow.WithMarasOrderAsync(); // still Received: the workflow has not started

        await Assert.ThrowsAsync<PermanentWorkException>(() => w.Tasks.HandleDispatchNoticeAsync(w.Notice()));
        Assert.Null(await w.Records.GetDispatchNoticeAsync("BH1042-SHIP-1", default));
    }

    [Fact]
    public async Task A_repeat_naming_a_different_shipment_is_a_conflict_and_is_not_applied()
    {
        var w = await Workflow.WithMarasOrderAsync();
        await w.StartAsync();
        await w.Records.TryRecordDispatchNoticeAsync(w.Notice(), default); // recorded, not applied

        var outcome = await w.Tasks.HandleDispatchNoticeAsync(w.Notice() with { ShipmentId = "SH801" });

        Assert.Equal(NoticeOutcome.Conflict, outcome);
        Assert.Equal("ShipmentRequested", (await w.OrderAsync()).Status);
    }

    [Fact]
    public async Task A_confirmed_refund_cannot_regress_to_Requested_or_Unknown()
    {
        var records = new InMemoryWorkflowRecords();
        var now = DateTimeOffset.Parse("2026-10-13T14:02:15Z");
        OperationRecord Op(string state) => new("BH1042-REFUND-1", "Refund", "BH1042", state, null, now);
        Assert.True(await records.SaveOperationAsync(Op("Requested"), default));
        Assert.True(await records.SaveOperationAsync(Op("Confirmed"), default));

        Assert.False(await records.SaveOperationAsync(Op("Unknown"), default));
        Assert.False(await records.SaveOperationAsync(Op("Requested"), default));
        Assert.Equal("Confirmed", (await records.GetOperationAsync("BH1042-REFUND-1", default))!.State);
    }

    [Fact]
    public async Task Reconciliation_reports_a_parcel_that_left_while_the_order_never_recorded_it()
    {
        var w = await Workflow.WithMarasOrderAsync();
        await w.StartAsync();
        await w.Records.TryRecordDispatchNoticeAsync(w.Notice(), default); // the adapter stopped before applying it
        var alerts = new ListAlerts();
        var reconciliation = new ReservationReconciliation(w.Warehouse, w.Store, w.Records, alerts, w.Clock);

        Assert.Empty(await reconciliation.RunAsync()); // within 15 minutes: not yet a difference
        w.Clock.Now = w.Clock.Now.AddMinutes(20);
        var differences = await reconciliation.RunAsync();

        Assert.Contains(differences, d => d.Contains("left the warehouse as SH800") && d.Contains("still ShipmentRequested"));

        await w.Tasks.HandleDispatchNoticeAsync(w.Notice()); // the warehouse resends; the repeat applies it
        Assert.Empty(await reconciliation.RunAsync());
    }

    [Fact]
    public async Task Replaying_a_shipped_orders_OrderReceived_repeats_no_business_operation()
    {
        var w = await Workflow.WithMarasOrderAsync();
        await w.StartAsync();
        await w.Tasks.HandleDispatchNoticeAsync(w.Notice());
        var replay = Envelope("OrderReceived", revision: 1).Replace("\"version\":\"0\",", "\"version\":\"0\",\"replay-name\":\"loyalty-backfill\",", StringComparison.Ordinal);

        var outcome = await w.Coordinator.ProcessAsync(replay);

        Assert.Equal(WorkOutcome.AlreadyDone, outcome);
        Assert.Single(w.Sfn.Executions);
        Assert.Equal(1, w.Payments.MoneyTaken);
    }

    [Fact]
    public async Task A_consumer_crash_between_recording_and_applying_leaves_neither()
    {
        var w = await Workflow.WithMarasOrderAsync();
        w.Store.BeforeNextTransition = _ => throw new InvalidOperationException("crash inside the transaction");

        await Assert.ThrowsAsync<InvalidOperationException>(() => w.Tasks.RecordAsync(new RecordTaskInput("BH1042", "StockReserved", "R501", w.Clock.Now.AddMinutes(30))));

        var order = await w.OrderAsync();
        Assert.Equal(("Received", 1), (order.Status, order.Revision));         // the change did not happen
        Assert.DoesNotContain("StockReserved", w.Store.EventTypesFor("BH1042")); // and neither did its news
    }

    private static string Envelope(string type, int revision) =>
        $$$"""{"version":"0","id":"x","detail-type":"{{{type}}}","source":"brighthome.orders","time":"2026-10-13T14:02:15Z","detail":{"eventId":"E100","schemaVersion":"1","orderId":"BH1042","orderRevision":{{{revision}}},"customerId":"C2207","items":[{"productCode":"LAMP01","quantity":1}],"total":"31.22","currency":"USD"}}""";

    /// <summary>The order process, wired with in-memory partners and the local state machine runner.</summary>
    private sealed class Workflow
    {
        public MovableClock Clock { get; } = new();
        public InMemoryOrderStore Store { get; } = new();
        public InMemoryWarehouse Warehouse { get; }
        public InMemoryPaymentProvider Payments { get; } = new();
        public InMemoryWorkflowRecords Records { get; } = new();
        public LocalStepFunctions Sfn { get; }
        public OrderWorkflowTasks Tasks { get; }
        public OrderCoordinator Coordinator { get; }

        private Workflow()
        {
            Warehouse = new InMemoryWarehouse(Clock);
            var definition = File.ReadAllText(Path.Combine(StageRoot(), "workflow", "order-process.asl.json"));
            Sfn = new LocalStepFunctions(definition, Clock);
            var alerts = new ListAlerts();
            Tasks = new OrderWorkflowTasks(Store, Records, Warehouse, Payments, Sfn, alerts, Clock);
            Coordinator = new OrderCoordinator(Store, Sfn, alerts);
            Sfn.Function<OrderTaskInput, ReserveTaskResult>("WarehouseReserve", Tasks.ReserveStockAsync);
            Sfn.Function<RecordTaskInput, RecordTaskResult>("RecordOrderState", Tasks.RecordAsync);
            Sfn.Function<OrderTaskInput, PaymentTaskResult>("CapturePayment", Tasks.CapturePaymentAsync);
            Sfn.Function<OrderTaskInput, PaymentTaskResult>("ResolvePayment", Tasks.ResolvePaymentAsync);
            Sfn.Function<OrderTaskInput, ShipmentTaskResult>("RequestShipment", Tasks.RequestShipmentAsync);
            Sfn.Function<WaitTaskInput, string>("RegisterDispatchWait", Tasks.RegisterDispatchWaitAsync);
            Sfn.Function<OrderTaskInput, CompensationResult>("VoidAuthorization", Tasks.VoidAuthorizationAsync);
            Sfn.Function<OrderTaskInput, CompensationResult>("ReleaseStock", Tasks.ReleaseStockAsync);
            Sfn.Function<OrderTaskInput, CompensationResult>("RefundPayment", Tasks.RefundPaymentAsync);
        }

        public static async Task<Workflow> WithMarasOrderAsync()
        {
            var w = new Workflow();
            await new OrderService(w.Store, w.Clock).ReceiveAsync(MarasOrder, "C2207", "https://example/orders/");
            return w;
        }

        public Task<WorkOutcome> StartAsync() => Coordinator.ProcessAsync(Envelope("OrderReceived", 1));
        public async Task<OrderRecord> OrderAsync() => (await Store.GetOrderAsync("BH1042", default))!;
        public DispatchNotice Notice() => new("BH1042-SHIP-1", "BH1042", "SH800", "TRK-55102", Clock.Now);

        private static string StageRoot()
        {
            var dir = new DirectoryInfo(AppContext.BaseDirectory);
            while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "workflow", "order-process.asl.json"))) dir = dir.Parent;
            return dir?.FullName ?? throw new InvalidOperationException("stage root not found");
        }
    }
}
