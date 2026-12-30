// Stage 14 runs the same scenarios as Stage 13 ("Recover without making things worse"):
// Chapter 14 adds tests and a pipeline, not new behavior. Stage 13 builds on Stage 9's workflow, adding: replay safeguards in every consumer, an archive of the
// bus's events, a check for orders left behind, a reservations reconciliation, and a
// dead-letter redrive that checks each message before moving it. No AWS calls are made.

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

Console.WriteLine("Stage 14 scenarios, the same as Stage 13 (local state machine runner and in-memory partners; no AWS calls are made)\n");

// ---------------------------------------------------------------- 1. the order path still works
{
    var w = World.Create(definition);
    var bh = await w.PlaceOrder(Order("S900"));
    await w.Coordinator.ProcessAsync(await w.OrderReceivedMessage(bh));
    await w.Tasks.HandleDispatchNoticeAsync(w.Notice(bh));
    Check("BH1042 is reserved, paid and shipped, as in Stage 9", (await w.Get(bh)).Status == "Shipped");
}

// ---------------------------------------------------------------- 2. replaying events safely
{
    var w = World.Create(definition);
    var bh = await w.PlaceOrder(Order("S900"));
    var e100 = await w.OrderReceivedMessage(bh);
    var email = new InMemoryEmail();
    var notifier = new CustomerNotifier(new InMemoryCustomers(), email, new InMemoryNotificationLog());
    var reportingStore = new InMemoryReporting();
    var reporting = new ReportingWorker(reportingStore, w.Clock);
    await notifier.ProcessAsync(e100);
    await reporting.ProcessAsync(e100);

    var replay = World.AsReplay(e100);
    w.Clock.Now = w.Clock.Now.AddDays(3);
    var toNotifier = await notifier.ProcessAsync(replay);
    var toReporting = await reporting.ProcessAsync(replay);
    var toCoordinator = await w.Coordinator.ProcessAsync(replay);
    Check("A replayed E100, three days later: the notifier refuses it, reporting recognizes it, the coordinator starts nothing",
        toNotifier == WorkOutcome.Refused && toReporting == WorkOutcome.AlreadyDone && toCoordinator == WorkOutcome.AlreadyDone
        && email.Sent.Count == 1 && reportingStore.Counters["ORDERS#2026-10-13T14"] == 1,
        $"notifier: {toNotifier}; reporting: {toReporting}; coordinator: {toCoordinator}; emails: {email.Sent.Count}; orders counted: {reportingStore.Counters["ORDERS#2026-10-13T14"]}");

    w.Clock.Now = w.Clock.Now.AddDays(42); // 45 days after the order: reporting no longer remembers E100
    var old = await reporting.ProcessAsync(replay);
    Check("Replayed 45 days later, past reporting's 30-day memory, the event is refused rather than counted a second time",
        old == WorkOutcome.Refused && reportingStore.Counters["ORDERS#2026-10-13T14"] == 1,
        $"reporting: {old}. The safe way to use history this old is to rebuild into a new table (Chapter 13).");
}

// ---------------------------------------------------------------- 3. orders left behind
{
    var w = World.Create(definition);
    var never = await w.PlaceOrder(Order("S900"));            // BH1042: its OrderReceived never reaches the coordinator
    var failed = await w.PlaceOrder(Order("S901"));           // BH1043: its workflow fails before recording anything
    w.FailReserveAfterWarehouse = true;
    await w.Coordinator.ProcessAsync(await w.OrderReceivedMessage(failed));
    w.FailReserveAfterWarehouse = false;
    w.Clock.Now = w.Clock.Now.AddMinutes(8);
    var fresh = await w.PlaceOrder(Order("S902"));            // BH1044: placed two minutes before the check
    w.Clock.Now = w.Clock.Now.AddMinutes(3);
    var check = new StrandedOrderCheck(w.Store, w.Sfn, w.Alerts, w.Clock);
    var found = await check.RunAsync();
    Check("Eleven minutes on, the check finds the two orders still Received with nothing running for them, and leaves the new one alone",
        found.SequenceEqual([never, failed]) && w.Alerts.Raised.Count == 2,
        [$"found: {string.Join(", ", found)} (not {fresh})", .. w.Alerts.Raised]);
}

// ---------------------------------------------------------------- 4. reconciliation finds what nobody noticed
{
    var w = World.Create(definition);
    w.Payments.DeclineAll = true;
    w.Warehouse.LoseNextRelease = true; // the release "succeeds" but the warehouse keeps the lamp
    var declined = await w.PlaceOrder(Order("S900"));
    await w.Coordinator.ProcessAsync(await w.OrderReceivedMessage(declined));
    w.Payments.DeclineAll = false;
    var shipped = await w.PlaceOrder(Order("S901"));
    await w.Coordinator.ProcessAsync(await w.OrderReceivedMessage(shipped));
    await w.Tasks.HandleDispatchNoticeAsync(w.Notice(shipped));
    var reconciliation = new ReservationReconciliation(w.Warehouse, w.Store, w.Records, w.Alerts, w.Clock);
    var differences = await reconciliation.RunAsync();
    Check("The hourly reconciliation finds a reservation still held for a declined order, and nothing wrong with the shipped one",
        differences.Count == 1 && differences[0].Contains("PaymentDeclined", StringComparison.Ordinal),
        $"difference: {differences.SingleOrDefault()}");
}

{
    var w = World.Create(definition);
    var bh = await w.PlaceOrder(Order("S900"));
    await w.Coordinator.ProcessAsync(await w.OrderReceivedMessage(bh));
    await w.Records.TryRecordDispatchNoticeAsync(w.Notice(bh), default); // the adapter stopped before applying the notice
    w.Clock.Now = w.Clock.Now.AddMinutes(20);
    var differences = await new ReservationReconciliation(w.Warehouse, w.Store, w.Records, w.Alerts, w.Clock).RunAsync();
    Check("The reconciliation also finds a parcel that left the warehouse while the order never recorded it",
        differences.Count == 1 && differences[0].Contains("left the warehouse as SH800", StringComparison.Ordinal),
        $"difference: {differences.SingleOrDefault()}");
}

// ---------------------------------------------------------------- 5. redriving a dead-letter queue, with checks
{
    var w = World.Create(definition);
    var done = await w.PlaceOrder(Order("S900"));
    var doneMessage = await w.OrderReceivedMessage(done);
    await w.Coordinator.ProcessAsync(doneMessage);                  // BH1042 has moved on
    var waiting = await w.PlaceOrder(Order("S901"));
    var waitingMessage = await w.OrderReceivedMessage(waiting);    // BH1043's message failed five times and was moved aside
    var dlq = new List<string> { doneMessage, waitingMessage, "{ not json" };
    var source = new List<string>();
    var redrive = new CoordinatorRedrive(new InMemoryDeadLetterQueue(dlq, source), w.Store);

    var dry = await redrive.RunAsync(batchSize: 10, dryRun: true);
    var real = await redrive.RunAsync(batchSize: 10, dryRun: false);
    var restarted = await w.Coordinator.ProcessAsync(source.Single());
    Check("Redrive checks each message: only BH1043, still Received, goes back; the others stay for a person. A dry run moves nothing",
        dry.Count(d => d.Decision == "would move back") == 1 && source.Count == 1 && dlq.Count == 2 && restarted == WorkOutcome.Done,
        [.. real.Select(d => $"{d.What}: {d.Decision}"), $"the coordinator then starts order-{waiting}: {restarted}"]);
}

Console.WriteLine(failures == 0 ? "All scenarios behaved as the book describes." : $"{failures} scenario(s) did not behave as described.");
return failures == 0 ? 0 : 1;

static string FindStageRoot()
{
    var dir = new DirectoryInfo(AppContext.BaseDirectory);
    while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "workflow", "order-process.asl.json"))) dir = dir.Parent;
    return dir?.FullName ?? throw new InvalidOperationException("run from inside stage-14-delivery");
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
