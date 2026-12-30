// Chapter 7 scenarios: "Tell every team that needs to know".
// The dispatcher publishes to an event bus; rules copy each event to the queue of every
// subscriber that asked for it: the order coordinator, customer notifications, reporting.

using System.Text.Json;
using BrightHome.Orders;
using BrightHome.Stage07.Scenarios;

const string Mara = "C2207";
const string StatusUrl = "https://api.brighthome.example/orders/";

string Order(string key, string product = "LAMP01") => $$"""
{ "submissionKey": "{{key}}", "customerId": "C2207",
  "items": [ { "productCode": "{{product}}", "quantity": 1 } ],
  "deliveryAddress": { "line1": "14 Orchard Row", "city": "Columbus", "state": "OH", "zipCode": "43215-1204", "country": "US" },
  "paymentAuthorization": "PA311", "currency": "USD" }
""";

var clock = new MovableClock();
var store = new InMemoryOrderStore();
var bus = new InMemoryEventBus();
var service = new OrderService(store, clock);
var dispatcher = new Dispatcher(store, bus, clock);

// The three rules from Figure 7.1, each with its own queue.
var coordinatorQueue = bus.AddRule("order-received-to-coordinator", t => t == "OrderReceived");
var notificationsQueue = bus.AddRule("customer-notifications", t => t is "OrderReceived" or "StockUnavailable");
var reportingQueue = bus.AddRule("all-order-events-to-reporting", _ => true);

var coordinator = new ReserveStockWorker(store, new InMemoryWarehouse(clock), clock);
var email = new InMemoryEmail();
var notifier = new CustomerNotifier(new InMemoryCustomers(), email, new InMemoryNotificationLog());
var reportingStore = new InMemoryReporting();
var reporting = new ReportingWorker(reportingStore);
int failures = 0;

void Check(string title, bool ok, params string[] observed)
{
    if (!ok) failures++;
    Console.WriteLine($"{(ok ? "PASS" : "FAIL")}  {title}");
    foreach (var line in observed) Console.WriteLine("      " + line);
    Console.WriteLine();
}

async Task Drain(List<string> queue, IEventHandler handler)
{
    foreach (var m in queue.ToList()) { await handler.ProcessAsync(m); queue.Remove(m); }
}

Console.WriteLine("Stage 7 scenarios (in-memory bus, queues and stores; no AWS calls are made)\n");

// 1. One event, three subscribers.
await service.ReceiveAsync(Order("S900"), Mara, StatusUrl);
await dispatcher.DispatchAsync(store.PendingNow());
using (var env = JsonDocument.Parse(bus.LastEnvelope))
{
    var d = env.RootElement.GetProperty("detail");
    Check("E100 reaches the bus shaped as Chapter 7 shows: source, detail-type, and a detail with no address",
        env.RootElement.GetProperty("source").GetString() == "brighthome.orders"
        && env.RootElement.GetProperty("detail-type").GetString() == "OrderReceived"
        && d.GetProperty("eventId").GetString() == "E100" && d.GetProperty("total").GetString() == "31.22"
        && !bus.LastEnvelope.Contains("Orchard"),
        $"detail: {d.GetRawText()}");
}
Check("Each subscriber's queue receives its own copy of E100",
    coordinatorQueue.Count == 1 && notificationsQueue.Count == 1 && reportingQueue.Count == 1,
    $"coordinator {coordinatorQueue.Count}, notifications {notificationsQueue.Count}, reporting {reportingQueue.Count}");

await Drain(coordinatorQueue, coordinator);
await Drain(notificationsQueue, notifier);
await Drain(reportingQueue, reporting);
Check("The coordinator reserves stock, Mara gets one email, and reporting counts one order",
    (await store.GetOrderAsync("BH1042", default))!.Status == "StockReserved" && email.Sent.Count == 1
    && reportingStore.Counters["ORDERS#2026-10-13T14"] == 1,
    $"email: {email.Sent[0]}", $"reporting: {string.Join(", ", reportingStore.Counters.Select(c => c.Key + "=" + c.Value))}");

// 2. The status change publishes its own news (E101 StockReserved) through the outbox.
await dispatcher.DispatchAsync(store.PendingNow());
Check("StockReserved (E101) goes only to reporting; Mara is not emailed about it",
    coordinatorQueue.Count == 0 && notificationsQueue.Count == 0 && reportingQueue.Count == 1);
await Drain(reportingQueue, reporting);

// 3. A repeated event, as after a dispatcher crash.
await service.ReceiveAsync(Order("S901"), Mara, StatusUrl);
var e102 = store.PendingNow().Single();
await dispatcher.DispatchAsync([e102]);
await bus.PublishAsync([e102], default); // the same news published twice
await Drain(notificationsQueue, notifier);
await Drain(reportingQueue, reporting);
Check("E102 delivered twice: reporting counts it once and Mara gets one email",
    reportingStore.Counters["ORDERS#2026-10-13T14"] == 2 && email.Sent.Count == 2,
    $"orders counted this hour: {reportingStore.Counters["ORDERS#2026-10-13T14"]}; emails sent: {email.Sent.Count}");

// 4. Out of order: newer news first, then a late, older event.
await Drain(coordinatorQueue, coordinator);   // BH1043 is now StockReserved (revision 2)
await service.ReceiveAsync(Order("S902", "LAMP03"), Mara, StatusUrl);
var e104 = store.PendingNow().Single(e => e.EventType == "OrderReceived");
await dispatcher.DispatchAsync([e104]);
var lateReceived = notificationsQueue.Last();
notificationsQueue.Clear();
await Drain(coordinatorQueue, coordinator);   // green lamp: StockUnavailable (revision 2)
await dispatcher.DispatchAsync(store.PendingNow());
await Drain(notificationsQueue, notifier);    // "out of stock" email first
var late = await notifier.ProcessAsync(lateReceived);
Check("A late OrderReceived (revision 1) after StockUnavailable (revision 2) is ignored",
    late == WorkOutcome.AlreadyDone && email.Sent.Last().Contains("About your order BH1044"),
    $"last email: {email.Sent.Last()}; late event: {late}");

// 5. Competing consumers: two applications sharing ONE queue each see only part of the work.
var shared = new Queue<int>(Enumerable.Range(1, 100));
int coordinatorSaw = 0, reportingSaw = 0;
for (int turn = 0; shared.Count > 0; turn++) { shared.Dequeue(); if (turn % 2 == 0) coordinatorSaw++; else reportingSaw++; }
Check("If the coordinator and reporting shared one queue, each would see about half of 100 orders",
    coordinatorSaw + reportingSaw == 100 && coordinatorSaw < 100 && reportingSaw < 100,
    $"coordinator saw {coordinatorSaw}, reporting saw {reportingSaw}. Separate queues give each its own copy.");

// 6. PutEvents partial failure: mark only accepted entries.
for (int i = 0; i < 3; i++) await service.ReceiveAsync(Order("S91" + i), Mara, StatusUrl);
var batch = store.PendingNow().Where(e => e.EventType == "OrderReceived").ToList();
bus.RejectEventIds.Add(batch[1].EventId);
var result = await dispatcher.DispatchAsync(batch);
var stillPending = store.PendingNow().Where(e => e.EventType == "OrderReceived").Select(e => e.EventId).ToList();
Check($"When the bus rejects {batch[1].EventId} in a batch of three, only the other two are marked Sent",
    result.Published == 2 && stillPending.SequenceEqual([batch[1].EventId]),
    $"published {result.Published}; still pending: {string.Join(", ", stillPending)}");

Console.WriteLine(failures == 0 ? "All scenarios behaved as the book describes." : $"{failures} scenario(s) did not behave as described.");
return failures == 0 ? 0 : 1;
