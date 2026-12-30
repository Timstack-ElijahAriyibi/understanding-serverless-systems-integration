// Chapter 9 scenarios: "Put dependent steps in the right order".
// The order coordinator starts one OrderProcess workflow per order. The workflow reserves
// stock, captures payment, requests shipment and waits for the warehouse's dispatch notice.
// The real state machine definition (workflow/order-process.asl.json) is run by a small
// local stand-in for Step Functions, so no AWS account is needed. See the README for
// what the stand-in does and does not imitate.

using BrightHome.Orders;
using BrightHome.Workflow.Local;

var definition = File.ReadAllText(Path.Combine(FindStageRoot(), "workflow", "order-process.asl.json"));

string Order(string key, string product = "LAMP01") => $$"""
{ "submissionKey": "{{key}}", "customerId": "C2207",
  "items": [ { "productCode": "{{product}}", "quantity": 1 } ],
  "deliveryAddress": { "line1": "14 Orchard Row", "city": "Columbus", "state": "OH", "zipCode": "43215-1204", "country": "US" },
  "paymentAuthorization": "PA311", "currency": "USD" }
""";

int failures = 0;
void Check(string title, bool ok, params string[] observed)
{
    if (!ok) failures++;
    Console.WriteLine($"{(ok ? "PASS" : "FAIL")}  {title}");
    foreach (var line in observed) Console.WriteLine("      " + line);
    Console.WriteLine();
}

Console.WriteLine("Stage 9 scenarios (local state machine runner and in-memory partners; no AWS calls are made)\n");

// ---------------------------------------------------------------- 1. the successful path
{
    var w = World.Create(definition);
    var bh = await w.PlaceOrder(Order("S900"));
    var e100 = await w.OrderReceivedMessage(bh);
    var outcome = await w.Coordinator.ProcessAsync(e100);
    var waiting = await w.Status(bh);
    w.Clock.Now = w.Clock.Now.AddHours(5).AddMinutes(38);
    var notice = await w.Tasks.HandleDispatchNoticeAsync(w.Notice(bh));
    var done = await w.Get(bh);
    Check("BH1042 on the successful path: reserved, paid once, shipment requested, then shipped when the notice arrives",
        outcome == WorkOutcome.Done && waiting == "ShipmentRequested" && notice == NoticeOutcome.Resumed
        && done.Status == "Shipped" && done.Revision == 5 && done.Reservation?.ReservationId == "R501"
        && done.PaymentCaptureId == "P700" && done.ShipmentId == "SH800" && w.Payments.MoneyTaken == 1,
        $"while waiting: {waiting}; after the notice: {done.Status}, revision {done.Revision}, {done.Reservation?.ReservationId}, {done.PaymentCaptureId}, {done.ShipmentId}",
        $"news written: {string.Join(", ", w.Store.EventTypesFor(bh))}",
        $"states entered: {string.Join(" > ", w.Sfn.Get("order-" + bh).History.Where(h => !h.Contains(':')))}");
}

// ---------------------------------------------------------------- 2. duplicate, late and replayed OrderReceived
{
    var w = World.Create(definition);
    var bh = await w.PlaceOrder(Order("S900"));
    var e100 = await w.OrderReceivedMessage(bh);
    await w.Coordinator.ProcessAsync(e100);
    var second = await w.Coordinator.ProcessAsync(e100); // delivered twice while the execution waits
    Check("E100 delivered twice while the workflow runs: one execution, and the coordinator treats the repeat as already started",
        second == WorkOutcome.AlreadyDone && w.Sfn.Executions.Count == 1,
        $"executions: {w.Sfn.Executions.Count}; second delivery: {second}");

    w.Clock.Now = w.Clock.Now.AddHours(6);
    await w.Tasks.HandleDispatchNoticeAsync(w.Notice(bh));
    w.Clock.Now = w.Clock.Now.AddDays(3);
    var late = await w.Coordinator.ProcessAsync(e100);
    w.Clock.Now = w.Clock.Now.AddDays(365);
    var veryLate = await w.Coordinator.ProcessAsync(e100);
    var replayed = await w.Coordinator.ProcessAsync(World.AsReplay(e100));
    Check("A late duplicate, a year-old copy after the name is released, and a replay all start nothing, because BH1042 is no longer Received",
        late == WorkOutcome.AlreadyDone && veryLate == WorkOutcome.AlreadyDone && replayed == WorkOutcome.AlreadyDone
        && w.Sfn.Executions.Count == 1 && w.Payments.MoneyTaken == 1,
        $"three days later: {late}; a year later: {veryLate}; replayed: {replayed}; executions: {w.Sfn.Executions.Count}");
}

// ---------------------------------------------------------------- 3. the payment reply is lost
{
    var w = World.Create(definition);
    w.Payments.LoseNextReply = true;
    var bh = await w.PlaceOrder(Order("S900"));
    await w.Coordinator.ProcessAsync(await w.OrderReceivedMessage(bh));
    var order = await w.Get(bh);
    Check("The capture succeeds but its reply is lost: a lookup by BH1042-PAYMENT-1 finds P700, and Mara is charged once",
        order.Status == "ShipmentRequested" && order.PaymentCaptureId == "P700" && w.Payments.MoneyTaken == 1,
        $"capture calls: {w.Payments.CaptureCalls}; money taken: {w.Payments.MoneyTaken}; order: {order.Status}");
}

// ---------------------------------------------------------------- 4. the outcome stays unknown for a while, or too long
{
    var w = World.Create(definition);
    w.Payments.LoseNextReply = true;
    w.Payments.LookupsUnknown = 3; // the provider cannot say, at first
    var bh = await w.PlaceOrder(Order("S900"));
    await w.Coordinator.ProcessAsync(await w.OrderReceivedMessage(bh));
    var order = await w.Get(bh);
    var history = w.Sfn.Get("order-" + bh).History;
    Check("PaymentOutcomeUnknown is recorded, ResolvePayment asks again later with the same key, and the order goes on once the answer is known",
        order.Status == "ShipmentRequested" && w.Store.EventTypesFor(bh).Contains("PaymentOutcomeUnknown") && w.Payments.MoneyTaken == 1,
        $"retries of ResolvePayment: {history.Count(h => h.StartsWith("ResolvePayment: retry", StringComparison.Ordinal))}; order: {order.Status}");

    var w2 = World.Create(definition);
    w2.Payments.LoseNextReply = true;
    w2.Payments.LookupsUnknown = 50;
    var bh2 = await w2.PlaceOrder(Order("S900"));
    await w2.Coordinator.ProcessAsync(await w2.OrderReceivedMessage(bh2));
    var held = await w2.Get(bh2);
    Check("If the provider still cannot say after six more attempts, the order is held for payment review, not failed or retried with a new key",
        held.Status == "OnHold" && held.HoldReason == "payment-review" && w2.Payments.CaptureCalls == 1,
        $"order: {held.Status} ({held.HoldReason}); capture calls: {w2.Payments.CaptureCalls}");
}

// ---------------------------------------------------------------- 5. callbacks at awkward times
{
    var w = World.Create(definition);
    var bh = await w.PlaceOrder(Order("S900"));
    NoticeOutcome? early = null;
    w.Sfn.BeforeState = (state, _) =>
    {
        // The warehouse is unusually quick: its notice arrives before the workflow stores its token.
        if (state == "WaitForDispatch" && early is null) early = w.Tasks.HandleDispatchNoticeAsync(w.Notice(bh)).GetAwaiter().GetResult();
    };
    await w.Coordinator.ProcessAsync(await w.OrderReceivedMessage(bh));
    var order = await w.Get(bh);
    Check("A dispatch notice that arrives before the token is stored is recorded first; the workflow finds it and completes at once",
        early == NoticeOutcome.RecordedEarly && order.Status == "Shipped",
        $"notice: {early}; order: {order.Status}");

    var again = await w.Tasks.HandleDispatchNoticeAsync(w.Notice(bh));
    Check("The same notice a second time is recognized as a duplicate and changes nothing",
        again == NoticeOutcome.Duplicate && (await w.Get(bh)).Revision == order.Revision,
        $"second notice: {again}; revision still {order.Revision}");

    var w3 = World.Create(definition);
    var bh3 = await w3.PlaceOrder(Order("S900"));
    await w3.Coordinator.ProcessAsync(await w3.OrderReceivedMessage(bh3));
    // The adapter recorded the first notice, then stopped before resuming the workflow.
    await w3.Records.TryRecordDispatchNoticeAsync(w3.Notice(bh3), default);
    var stalled = await w3.Status(bh3);
    var repeat = await w3.Tasks.HandleDispatchNoticeAsync(w3.Notice(bh3));
    Check("A notice recorded but never applied: the warehouse's repeat is not ignored, it resumes the waiting workflow",
        stalled == "ShipmentRequested" && repeat == NoticeOutcome.ResumedOnRepeat && (await w3.Status(bh3)) == "Shipped",
        $"before the repeat: {stalled}; repeat: {repeat}; after: {await w3.Status(bh3)}");

    var w2 = World.Create(definition);
    var bh2 = await w2.PlaceOrder(Order("S900"));
    await w2.Coordinator.ProcessAsync(await w2.OrderReceivedMessage(bh2));
    w2.Clock.Now = w2.Clock.Now.AddHours(48);
    await w2.Sfn.TimeOutAsync("order-" + bh2);
    var heldOrder = await w2.Get(bh2);
    var late = await w2.Tasks.HandleDispatchNoticeAsync(w2.Notice(bh2));
    var evidence = await w2.Records.GetDispatchNoticeAsync("BH1042-SHIP-1", default);
    Check("A notice after the 48-hour timeout: the order is already on hold, the late notice is still recorded as evidence, and someone is alerted",
        heldOrder.Status == "OnHold" && late == NoticeOutcome.RecordedTaskClosed && evidence is not null && w2.Alerts.Raised.Count == 1,
        $"order: {heldOrder.Status} ({heldOrder.HoldReason}); late notice: {late}; alert: {w2.Alerts.Raised.Single()}");
}

// ---------------------------------------------------------------- 6. compensations
{
    var w = World.Create(definition);
    var bh = await w.PlaceOrder(Order("S900", "LAMP03")); // green lamp: none in stock
    await w.Coordinator.ProcessAsync(await w.OrderReceivedMessage(bh));
    var order = await w.Get(bh);
    Check("No stock: StockUnavailable is recorded and the card authorization is voided, under its own key",
        order.Status == "StockUnavailable" && w.Payments.Voids.SequenceEqual(["BH1042-VOID-1"]) && w.Payments.MoneyTaken == 0,
        $"order: {order.Status}; voids: {string.Join(", ", w.Payments.Voids)}");

    var w2 = World.Create(definition);
    w2.Payments.DeclineAll = true;
    var bh2 = await w2.PlaceOrder(Order("S900"));
    await w2.Coordinator.ProcessAsync(await w2.OrderReceivedMessage(bh2));
    var declined = await w2.Get(bh2);
    Check("Payment declined: PaymentDeclined is recorded and reservation R501 is released, under BH1042-RELEASE-1",
        declined.Status == "PaymentDeclined" && w2.Warehouse.Releases.SequenceEqual(["BH1042-RELEASE-1"]),
        $"order: {declined.Status}; releases: {string.Join(", ", w2.Warehouse.Releases)}");

    var w3 = World.Create(definition);
    var bh3 = await w3.PlaceOrder(Order("S900"));
    var expired3 = false;
    w3.Sfn.BeforeState = (state, _) => { if (state == "RequestShipment" && !expired3) { expired3 = true; w3.Clock.Now = w3.Clock.Now.AddMinutes(40); } };
    await w3.Coordinator.ProcessAsync(await w3.OrderReceivedMessage(bh3));
    var reReserved = await w3.Get(bh3);
    Check("Paid, but R501 expired before shipping: policy says reserve again (BH1042-RESERVE-2) and ship, without a second charge",
        reReserved.Status == "ShipmentRequested" && reReserved.Reservation?.ReservationId == "R502"
        && w3.Warehouse.Shipments.SequenceEqual(["BH1042-SHIP-2"]) && w3.Payments.MoneyTaken == 1,
        $"reservation now {reReserved.Reservation?.ReservationId}; shipments: {string.Join(", ", w3.Warehouse.Shipments)}; money taken: {w3.Payments.MoneyTaken}");

    var w4 = World.Create(definition);
    var bh4 = await w4.PlaceOrder(Order("S900"));
    var expired4 = false;
    w4.Sfn.BeforeState = (state, _) =>
    {
        if (state == "RequestShipment" && !expired4) { expired4 = true; w4.Clock.Now = w4.Clock.Now.AddMinutes(40); w4.Warehouse.SetStock("WH778", 0); }
    };
    await w4.Coordinator.ProcessAsync(await w4.OrderReceivedMessage(bh4));
    var refunded = await w4.Get(bh4);
    var refund = await w4.Records.GetOperationAsync("BH1042-REFUND-1", default);
    Check("Paid, R501 expired, and no stock left: refund under BH1042-REFUND-1, marked Confirmed only after the provider answers",
        refunded.Status == "Cancelled" && w4.Payments.Refunds.SequenceEqual(["BH1042-REFUND-1"]) && refund?.State == "Confirmed",
        $"order: {refunded.Status}; refund record: {refund?.State}");
}

// ---------------------------------------------------------------- 7. an order left behind, and its recovery
{
    var w = World.Create(definition);
    var bh = await w.PlaceOrder(Order("S900"));
    // A permission is removed by mistake: WarehouseReserve fails with an error the design
    // does not expect, AFTER the warehouse has already reserved the lamp.
    w.FailReserveAfterWarehouse = true;
    await w.Coordinator.ProcessAsync(await w.OrderReceivedMessage(bh));
    var execution = w.Sfn.Get("order-" + bh);
    var stranded = await w.Get(bh);
    Check("The execution fails at ReserveStock before recording anything: the order is still Received, and nothing is running for it",
        execution.Status == "FAILED" && stranded.Status == "Received" && w.Warehouse.HasReservation("BH1042-RESERVE-1"),
        $"execution: {execution.Status} in {execution.FinalState} ({execution.Error}); order: {stranded.Status}, revision {stranded.Revision}",
        $"the warehouse does hold a reservation under BH1042-RESERVE-1: {w.Warehouse.HasReservation("BH1042-RESERVE-1")}");

    w.Clock.Now = w.Clock.Now.AddMinutes(12); // the "still Received after 10 minutes" alarm has fired
    var repeat = await w.Coordinator.ProcessAsync(await w.OrderReceivedMessage(bh));
    Check("Sending E100 again does not recover it: the name is in use, the coordinator sees the failed execution, raises an alert and starts nothing",
        repeat == WorkOutcome.NeedsRecovery && w.Sfn.Executions.Count == 1 && w.Alerts.Raised.Single().StartsWith("OrderStranded", StringComparison.Ordinal),
        $"coordinator: {repeat}; alert: {w.Alerts.Raised.Single()}");

    // The permission is restored. Within 14 days, and with the definition unchanged, the team redrives.
    w.FailReserveAfterWarehouse = false;
    var stockBefore = w.Warehouse.Available("WH778");
    await w.Sfn.RedriveAsync("order-" + bh);
    var recovered = await w.Get(bh);
    Check("Redrive runs ReserveStock again with the same key: the warehouse returns the existing R501, so only one lamp is ever reserved",
        recovered.Status == "ShipmentRequested" && recovered.Reservation?.ReservationId == "R501"
        && w.Warehouse.Available("WH778") == stockBefore && w.Payments.MoneyTaken == 1,
        $"order: {recovered.Status} with {recovered.Reservation?.ReservationId}; WH778 available before and after redrive: {stockBefore}, {w.Warehouse.Available("WH778")}");
}

// ---------------------------------------------------------------- 8. two people recover the same order at once
{
    var w = World.Create(definition);
    var bh = await w.PlaceOrder(Order("S900"));
    w.FailReserveAfterWarehouse = true;
    await w.Coordinator.ProcessAsync(await w.OrderReceivedMessage(bh));
    w.FailReserveAfterWarehouse = false;
    var input = """{"orderId":"BH1042","eventId":"E100","attempt":1}""";
    var first = await w.Sfn.StartAsync("order-BH1042-recovery-1", input, default);
    var second = await w.Sfn.StartAsync("order-BH1042-recovery-1", input, default);
    var order = await w.Get(bh);
    Check("Two recovery attempts use the runbook's fixed name: the second is refused, and the order moves forward once",
        first == StartResult.Started && second != StartResult.Started && order.Status == "ShipmentRequested" && w.Payments.MoneyTaken == 1,
        $"first: {first}; second: {second}; order: {order.Status}; money taken: {w.Payments.MoneyTaken}");
}

// ---------------------------------------------------------------- 9. retries that are safe
{
    var w = World.Create(definition);
    w.Warehouse.UnavailableFor = 2;      // the warehouse misses two calls
    w.ThrottleReserveTimes = 1;          // and the function is throttled once (reserved concurrency 2)
    var bh = await w.PlaceOrder(Order("S900"));
    await w.Coordinator.ProcessAsync(await w.OrderReceivedMessage(bh));
    var order = await w.Get(bh);
    var retries = w.Sfn.Get("order-" + bh).History.Where(h => h.StartsWith("ReserveStock: retry", StringComparison.Ordinal)).ToList();
    Check("A throttled call and a warehouse outage are retried by the workflow; with one key, one lamp is reserved",
        order.Status == "ShipmentRequested" && retries.Count == 3 && w.Warehouse.Available("WH778") == 139,
        $"retries: {string.Join("; ", retries)}; WH778 left: {w.Warehouse.Available("WH778")}");

    // A Record step that runs again after it already succeeded (as after a retry) changes nothing.
    var before = await w.Get(bh);
    var repeat = await w.Tasks.RecordAsync(new RecordTaskInput(bh, "ShipmentRequested"));
    Check("A repeated Record step finds the status already recorded: no second change, no second event",
        repeat.Outcome == "AlreadyRecorded" && (await w.Get(bh)).Revision == before.Revision,
        $"outcome: {repeat.Outcome}; revision {before.Revision}");
}

Console.WriteLine(failures == 0 ? "All scenarios behaved as the book describes." : $"{failures} scenario(s) did not behave as described.");
return failures == 0 ? 0 : 1;

static string FindStageRoot()
{
    var dir = new DirectoryInfo(AppContext.BaseDirectory);
    while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "workflow", "order-process.asl.json"))) dir = dir.Parent;
    return dir?.FullName ?? throw new InvalidOperationException("run from inside stage-09-workflow");
}

/// <summary>Everything one scenario needs, wired together.</summary>
sealed class World
{
    public required MovableClock Clock { get; init; }
    public required InMemoryOrderStore Store { get; init; }
    public required InMemoryEventBus Bus { get; init; }
    public required List<string> CoordinatorQueue { get; init; }
    public required InMemoryWarehouse Warehouse { get; init; }
    public required InMemoryPaymentProvider Payments { get; init; }
    public required InMemoryWorkflowRecords Records { get; init; }
    public required ListAlerts Alerts { get; init; }
    public required LocalStepFunctions Sfn { get; init; }
    public required OrderWorkflowTasks Tasks { get; init; }
    public required OrderCoordinator Coordinator { get; init; }
    public required OrderService Service { get; init; }
    public required Dispatcher Dispatcher { get; init; }
    public bool FailReserveAfterWarehouse { get; set; }
    public int ThrottleReserveTimes { get; set; }

    public static World Create(string definition)
    {
        var clock = new MovableClock();
        var store = new InMemoryOrderStore();
        var bus = new InMemoryEventBus();
        var queue = bus.AddRule("order-received-to-coordinator", t => t == "OrderReceived");
        var warehouse = new InMemoryWarehouse(clock);
        var payments = new InMemoryPaymentProvider();
        var records = new InMemoryWorkflowRecords();
        var alerts = new ListAlerts();
        var sfn = new LocalStepFunctions(definition, clock);
        var tasks = new OrderWorkflowTasks(store, records, warehouse, payments, sfn, alerts, clock);
        World? world = null;
        sfn.Function<OrderTaskInput, ReserveTaskResult>("WarehouseReserve", async (i, ct) =>
        {
            if (world!.ThrottleReserveTimes > 0) { world.ThrottleReserveTimes--; throw new NamedErrorException("Lambda.TooManyRequestsException", "throttled"); }
            var result = await tasks.ReserveStockAsync(i, ct);
            if (world.FailReserveAfterWarehouse) throw new NamedErrorException("AccessDeniedException", "simulated: the function's role may not read the Orders table");
            return result;
        });
        sfn.Function<RecordTaskInput, RecordTaskResult>("RecordOrderState", tasks.RecordAsync);
        sfn.Function<OrderTaskInput, PaymentTaskResult>("CapturePayment", tasks.CapturePaymentAsync);
        sfn.Function<OrderTaskInput, PaymentTaskResult>("ResolvePayment", tasks.ResolvePaymentAsync);
        sfn.Function<OrderTaskInput, ShipmentTaskResult>("RequestShipment", tasks.RequestShipmentAsync);
        sfn.Function<WaitTaskInput, string>("RegisterDispatchWait", tasks.RegisterDispatchWaitAsync);
        sfn.Function<OrderTaskInput, CompensationResult>("VoidAuthorization", tasks.VoidAuthorizationAsync);
        sfn.Function<OrderTaskInput, CompensationResult>("ReleaseStock", tasks.ReleaseStockAsync);
        sfn.Function<OrderTaskInput, CompensationResult>("RefundPayment", tasks.RefundPaymentAsync);
        world = new World
        {
            Clock = clock, Store = store, Bus = bus, CoordinatorQueue = queue, Warehouse = warehouse, Payments = payments,
            Records = records, Alerts = alerts, Sfn = sfn, Tasks = tasks,
            Coordinator = new OrderCoordinator(store, sfn, alerts),
            Service = new OrderService(store, clock),
            Dispatcher = new Dispatcher(store, bus, clock),
        };
        return world;
    }

    public async Task<string> PlaceOrder(string body)
    {
        var reply = await Service.ReceiveAsync(body, "C2207", "https://api.brighthome.example/orders/");
        return System.Text.Json.JsonDocument.Parse(reply.Body).RootElement.GetProperty("orderId").GetString()!;
    }

    /// <summary>OrderReceived for this order, exactly as the coordinator's queue would deliver it.</summary>
    public async Task<string> OrderReceivedMessage(string orderId)
    {
        var e = Store.PendingNow().FirstOrDefault(x => x.OrderId == orderId && x.EventType == "OrderReceived");
        if (e is not null) await Dispatcher.DispatchAsync([e]);
        return CoordinatorQueue.Last(m => m.Contains($"\"orderId\":\"{orderId}\"", StringComparison.Ordinal));
    }

    public static string AsReplay(string envelope) => envelope.Replace("\"version\":\"0\",", "\"version\":\"0\",\"replay-name\":\"loyalty-backfill\",", StringComparison.Ordinal);

    public DispatchNotice Notice(string orderId) => new(orderId + "-SHIP-1", orderId, "SH800", "TRK-55102", Clock.GetUtcNow());

    public async Task<OrderRecord> Get(string orderId) => (await Store.GetOrderAsync(orderId, default))!;

    public async Task<string> Status(string orderId) => (await Get(orderId)).Status;
}
