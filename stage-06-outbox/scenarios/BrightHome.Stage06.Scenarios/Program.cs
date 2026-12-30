// Chapter 6 scenarios: "Save the order and the news together".
// ReceiveOrder now writes the order, its submission and an outbox item in one
// transaction. The dispatcher publishes outbox items; the sweep catches any it missed.

using BrightHome.Orders;
using BrightHome.Stage06.Scenarios;

const string Mara = "C2207";
const string StatusUrl = "https://api.brighthome.example/orders/";

string Order(string key) => $$"""
{ "submissionKey": "{{key}}", "customerId": "C2207",
  "items": [ { "productCode": "LAMP01", "quantity": 1 } ],
  "deliveryAddress": { "line1": "14 Orchard Row", "city": "Columbus", "state": "OH", "zipCode": "43215-1204", "country": "US" },
  "paymentAuthorization": "PA311", "currency": "USD" }
""";

var clock = new MovableClock();
var store = new InMemoryOrderStore();
var publisher = new InMemoryPublisher();   // stands in for the reserve-stock queue
var warehouse = new InMemoryWarehouse(clock);
var service = new OrderService(store, clock);
var dispatcher = new Dispatcher(store, publisher, clock);
var sweep = new OutboxSweep(store, dispatcher, clock);
var worker = new ReserveStockWorker(store, warehouse, clock);
int failures = 0;

void Check(string title, bool ok, params string[] observed)
{
    if (!ok) failures++;
    Console.WriteLine($"{(ok ? "PASS" : "FAIL")}  {title}");
    foreach (var line in observed) Console.WriteLine("      " + line);
    Console.WriteLine();
}

Console.WriteLine("Stage 6 scenarios (in-memory store, queue and warehouse; no AWS calls are made)\n");

// 1. One transaction, three items, and nothing sent yet.
var reply = await service.ReceiveAsync(Order("S900"), Mara, StatusUrl);
var e100 = store.Outbox("E100");
Check("Accepting BH1042 records OUTBOX#E100 (OrderReceived, revision 1) in the same transaction, and sends nothing itself",
    reply.StatusCode == 202 && e100.EventType == "OrderReceived" && e100.OrderId == "BH1042" && e100.PublishStatus == "Pending"
    && publisher.Messages.Count == 0,
    $"reply {reply.StatusCode}; outbox E100 {e100.EventType} for {e100.OrderId}, {e100.PublishStatus}; messages sent so far: {publisher.Messages.Count}");

// 2. The dispatcher publishes, then marks Sent.
var r1 = await dispatcher.DispatchAsync([e100]);
Check("The dispatcher publishes E100 and marks it Sent",
    r1.Published == 1 && store.Outbox("E100").PublishStatus == "Sent" && publisher.Messages.Count == 1,
    $"message: {publisher.Messages[0]}");
await worker.ProcessAsync(publisher.Messages[0]);
Check("The worker reserves stock for BH1042 from E100", (await store.GetOrderAsync("BH1042", default))!.Status == "StockReserved");

// 3. The dispatcher crashes after publishing, before marking (the middle row of the chapter's table).
await service.ReceiveAsync(Order("S901"), Mara, StatusUrl);
var crashing = new Dispatcher(store, publisher, clock) { AfterPublish = _ => throw new InvalidOperationException("simulated crash") };
var r2 = await crashing.DispatchAsync([store.Outbox("E101")]);
Check("A crash between publishing and marking leaves E101 Pending, although it was published",
    r2.Failed.Contains("E101") && store.Outbox("E101").PublishStatus == "Pending" && publisher.Messages.Count == 2,
    $"messages sent: {publisher.Messages.Count}; E101 is {store.Outbox("E101").PublishStatus}");

clock.Now = clock.Now.AddMinutes(4);
var early = await sweep.RunAsync();
Check("At four minutes the sweep leaves E101 alone (it only takes items pending for five minutes)",
    early.Published == 0 && store.Outbox("E101").PublishStatus == "Pending");

clock.Now = clock.Now.AddMinutes(2);
var late = await sweep.RunAsync();
Check("At six minutes the sweep publishes E101 again, with the same identity, and marks it Sent",
    late.Published == 1 && publisher.Messages.Count == 3 && publisher.Messages[1] == publisher.Messages[2]
    && store.Outbox("E101").PublishStatus == "Sent",
    $"second copy: {publisher.Messages[2]}");

var first = await worker.ProcessAsync(publisher.Messages[1]);
var second = await worker.ProcessAsync(publisher.Messages[2]);
Check("The worker acts on the first copy and recognizes the second: one lamp reserved for BH1043",
    first == WorkOutcome.Done && second == WorkOutcome.AlreadyDone && warehouse.Available("WH778") == 138,
    $"first copy {first}, second copy {second}; {warehouse.Available("WH778")} WH778 left");

// 4. The queue is down when the dispatcher runs (the first row of the table).
await service.ReceiveAsync(Order("S902"), Mara, StatusUrl);
publisher.FailNextPublish = true;
var r3 = await dispatcher.DispatchAsync([store.Outbox("E102")]);
Check("If publishing fails, E102 stays Pending and nothing is lost",
    r3.Failed.Contains("E102") && store.Outbox("E102").PublishStatus == "Pending");
clock.Now = clock.Now.AddMinutes(6);
await sweep.RunAsync();
Check("The sweep publishes E102 once the queue answers again", store.Outbox("E102").PublishStatus == "Sent");

// 5. Two dispatchers at once (the stream handler and the sweep): only one marks.
await service.ReceiveAsync(Order("S903"), Mara, StatusUrl);
var e103 = store.Outbox("E103");
var a = await dispatcher.DispatchAsync([e103]);
var b = await dispatcher.DispatchAsync([e103]); // a stale copy of the same pending item
Check("If two copies handle E103, both may publish, but only one marks it Sent",
    a.Published == 1 && b.AlreadyMarked == 1, $"first: published {a.Published}; second: alreadyMarked {b.AlreadyMarked}");

// 6. The Chapter 5 gap is gone.
var gone = await service.ReceiveAsync(Order("S904"), Mara, StatusUrl);
Check("Accepting an order no longer depends on the queue: the news waits safely in the outbox",
    gone.StatusCode == 202 && store.Outbox("E104").PublishStatus == "Pending",
    "Compare Stage 5's last scenario, where a queue failure left BH1045 forgotten.");

Console.WriteLine(failures == 0 ? "All scenarios behaved as the book describes." : $"{failures} scenario(s) did not behave as described.");
return failures == 0 ? 0 : 1;
