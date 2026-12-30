// Chapter 5 scenarios: "Let work wait its turn".
// Orders are accepted as in Chapter 4; this stage adds the reserve-stock queue and the
// ReserveStock worker. Each scenario prints what happened and checks it against the book.

using BrightHome.Orders;
using BrightHome.Stage05.Scenarios;

const string Mara = "C2207";
const string StatusUrl = "https://api.brighthome.example/orders/";

string Order(string key, string product = "LAMP01") => $$"""
{ "submissionKey": "{{key}}", "customerId": "C2207",
  "items": [ { "productCode": "{{product}}", "quantity": 1 } ],
  "deliveryAddress": { "line1": "14 Orchard Row", "city": "Columbus", "state": "OH", "zipCode": "43215-1204", "country": "US" },
  "paymentAuthorization": "PA311", "currency": "USD" }
""";

var clock = new StoryClock();
var store = new InMemoryOrderStore();
var queue = new InMemoryQueue();
var warehouse = new InMemoryWarehouse(clock);
var service = new OrderService(store, queue, clock);
var worker = new ReserveStockWorker(store, warehouse, clock);
int failures = 0;

void Check(string title, bool ok, params string[] observed)
{
    if (!ok) failures++;
    Console.WriteLine($"{(ok ? "PASS" : "FAIL")}  {title}");
    foreach (var line in observed) Console.WriteLine("      " + line);
    Console.WriteLine();
}

async Task<OrderRecord> Get(string id) => (await store.GetOrderAsync(id, default))!;

Console.WriteLine("Stage 5 scenarios (in-memory queue, store and warehouse; no AWS calls are made)\n");

// 1. The ordinary day.
await service.ReceiveAsync(Order("S900"), Mara, StatusUrl);
Check("Mara's order is saved and one reserve-stock message is queued",
    queue.Messages.Count == 1 && queue.Messages[0].Contains("\"orderId\":\"BH1042\""),
    $"queue: {queue.Messages[0]}");

var outcome = await worker.ProcessAsync(queue.Messages[0]);
var bh1042 = await Get("BH1042");
Check("The worker reserves one lamp: BH1042 is StockReserved with R501, expiring at 10:32:15",
    outcome == WorkOutcome.Done && bh1042.Status == "StockReserved" && bh1042.Reservation?.ReservationId == "R501"
    && bh1042.Revision == 2 && warehouse.Available("WH778") == 139,
    $"order: status {bh1042.Status}, reservation {bh1042.Reservation?.ReservationId}, expires {bh1042.Reservation?.ExpiresAt:HH:mm:ss}, revision {bh1042.Revision}",
    $"warehouse: {warehouse.Available("WH778")} WH778 left");

// 2. The same message delivered again (at-least-once delivery).
var repeat = await worker.ProcessAsync(queue.Messages[0]);
Check("The same message delivered a second time changes nothing",
    repeat == WorkOutcome.AlreadyDone && warehouse.Available("WH778") == 139 && warehouse.Calls == 1,
    $"outcome {repeat}; warehouse called {warehouse.Calls} time(s); {warehouse.Available("WH778")} WH778 left");

// 3. The bad day: the worker crashes after the warehouse reserved, before the order is updated.
await service.ReceiveAsync(Order("S901"), Mara, StatusUrl);
var crashing = new ReserveStockWorker(store, warehouse, clock)
{
    AfterWarehouseAnswered = _ => throw new InvalidOperationException("simulated crash"),
};
string? crash = null;
try { await crashing.ProcessAsync(queue.Messages[1]); } catch (InvalidOperationException ex) { crash = ex.Message; }
var afterCrash = await Get("BH1043");
Check("A crash after the warehouse acted leaves the order at Received, with R502 already taken",
    crash is not null && afterCrash.Status == "Received" && warehouse.Available("WH778") == 138,
    $"worker: {crash}; order: {afterCrash.Status}; warehouse: {warehouse.Available("WH778")} WH778 left");

var redelivered = await worker.ProcessAsync(queue.Messages[1]);
var bh1043 = await Get("BH1043");
Check("Redelivery after the visibility timeout reuses BH1043-RESERVE-1: still one lamp, R502",
    redelivered == WorkOutcome.Done && bh1043.Reservation?.ReservationId == "R502" && warehouse.Available("WH778") == 138,
    $"order: {bh1043.Status}, {bh1043.Reservation?.ReservationId}; warehouse: {warehouse.Available("WH778")} WH778 left");

// 4. No stock.
await service.ReceiveAsync(Order("S902", "LAMP03"), Mara, StatusUrl);
await worker.ProcessAsync(queue.Messages[2]);
var green = await Get("BH1044");
Check("An order for a lamp the warehouse does not have becomes StockUnavailable",
    green.Status == "StockUnavailable" && green.Reservation is null, $"order BH1044: {green.Status}");

// 5. A poison message: it fails every time, so it must not block the others.
string? poison = null;
try { await worker.ProcessAsync("""{"messageType":"ReserveStockRequested","orderId":"BH9999"}"""); }
catch (PermanentWorkException ex) { poison = ex.Message; }
Check("A message for an order that does not exist fails as permanent (bound for the dead-letter queue)",
    poison is not null, $"worker: {poison}");

// 6. The gap this design leaves (Chapter 6, "Two steps, one failure").
queue.FailNextSend = true;
var lost = await service.ReceiveAsync(Order("S903"), Mara, StatusUrl);
var retry = await service.ReceiveAsync(Order("S903"), Mara, StatusUrl);
var stuck = await Get("BH1045");
Check("If the queue does not answer, the order is saved but no message is sent, and the retry cannot fix it",
    lost.StatusCode == 503 && retry.StatusCode == 202 && stuck.Status == "Received" && queue.Messages.Count == 3,
    $"first reply {lost.StatusCode}; retry reply {retry.StatusCode} {retry.Body}",
    $"order BH1045: {stuck.Status}; messages ever queued: {queue.Messages.Count}. Nothing will ever process BH1045.",
    "Chapter 6 closes this gap with an outbox; see stage-06-outbox.");

Console.WriteLine(failures == 0 ? "All scenarios behaved as the book describes." : $"{failures} scenario(s) did not behave as described.");
return failures == 0 ? 0 : 1;
