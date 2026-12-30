// Chapter 4 scenarios: "Remember the order, even when Mara clicks twice".
// Each scenario sends a request to BrightHome's order logic and compares what
// comes back with what the book says you should observe.

using System.Text.Json;
using BrightHome.Orders;
using BrightHome.Stage04.Scenarios;

const string Mara = "C2207";
const string StatusUrl = "https://api.brighthome.example/orders/";

string Order(string key, int quantity = 1, string zipCode = "43215-1204", string customer = Mara) => $$"""
{
  "submissionKey": "{{key}}",
  "customerId": "{{customer}}",
  "items": [ { "productCode": "LAMP01", "quantity": {{quantity}} } ],
  "deliveryAddress": { "line1": "14 Orchard Row", "city": "Columbus", "state": "OH", "zipCode": "{{zipCode}}", "country": "US" },
  "paymentAuthorization": "PA311",
  "currency": "USD"
}
""";

var store = new InMemoryOrderStore();
var service = new OrderService(store, new StoryClock());
int failures = 0;

async Task Check(string title, Func<Task<ApiReply>> act, int expectedStatus, string expectedInBody)
{
    var reply = await act();
    bool ok = reply.StatusCode == expectedStatus && reply.Body.Contains(expectedInBody, StringComparison.Ordinal);
    if (!ok) failures++;
    Console.WriteLine($"{(ok ? "PASS" : "FAIL")}  {title}");
    Console.WriteLine($"      expected {expectedStatus} containing {expectedInBody}");
    Console.WriteLine($"      observed {reply.StatusCode} {reply.Body}");
    Console.WriteLine($"      orders stored so far: {store.OrderCount}");
    Console.WriteLine();
}

Console.WriteLine("Stage 4 scenarios (in-memory store; no AWS calls are made)\n");

await Check("Mara places her order with submission key S900",
    () => service.ReceiveAsync(Order("S900"), Mara, StatusUrl), 202, "\"orderId\":\"BH1042\"");

await Check("Her browser retries the same submission: the original order comes back",
    () => service.ReceiveAsync(Order("S900"), Mara, StatusUrl), 202, "\"orderId\":\"BH1042\"");

await Check("A retry with the ZIP code typed as '432151204' is recognized as the same purchase",
    () => service.ReceiveAsync(Order("S900", zipCode: "432151204"), Mara, StatusUrl), 202, "\"orderId\":\"BH1042\"");

await Check("S900 reused for a different purchase (two lamps) is refused",
    () => service.ReceiveAsync(Order("S900", quantity: 2), Mara, StatusUrl), 409, "already been used for a different order");

// Sam's double press: two requests with the same key, overlapping. Both take an
// order number before either tries to save, which is the dangerous interleaving.
var bothHaveNumbers = new TaskCompletionSource();
int arrived = 0;
store.AfterNumberTaken = () =>
{
    if (Interlocked.Increment(ref arrived) == 2) bothHaveNumbers.SetResult();
    return bothHaveNumbers.Task;
};
var press1 = service.ReceiveAsync(Order("S901", customer: "C3110"), "C3110", StatusUrl);
var press2 = service.ReceiveAsync(Order("S901", customer: "C3110"), "C3110", StatusUrl);
var replies = await Task.WhenAll(press1, press2);
store.AfterNumberTaken = null;
string IdOf(ApiReply r) => JsonDocument.Parse(r.Body).RootElement.GetProperty("orderId").GetString()!;
bool sameOrder = replies.All(r => r.StatusCode == 202) && IdOf(replies[0]) == IdOf(replies[1]);
if (!sameOrder) failures++;
Console.WriteLine($"{(sameOrder ? "PASS" : "FAIL")}  Sam presses twice at the same moment: both replies name one order");
Console.WriteLine($"      observed {replies[0].StatusCode} {replies[0].Body}");
Console.WriteLine($"      observed {replies[1].StatusCode} {replies[1].Body}");
Console.WriteLine($"      orders stored so far: {store.OrderCount} (one order number was taken and never used; that gap is harmless)");
Console.WriteLine();

store.FailNextCreate = true;
await Check("The database does not answer: no false promise, retry advised",
    () => service.ReceiveAsync(Order("S902"), Mara, StatusUrl), 503, "try again with the same submissionKey");

await Check("Retrying S902 with the same key now succeeds, creating exactly one order",
    () => service.ReceiveAsync(Order("S902"), Mara, StatusUrl), 202, "\"status\":\"Received\"");

await Check("Mara asks for the status of BH1042",
    () => service.GetStatusAsync("BH1042", Mara), 200, "\"status\":\"Received\"");

await Check("Another customer asks for BH1042: told it does not exist",
    () => service.GetStatusAsync("BH1042", "C3110"), 404, "order not found");

await Check("Nobody identified asks for BH1042",
    () => service.GetStatusAsync("BH1042", null), 401, "not identified");

await Check("Quantity 0 is refused before anything is stored",
    () => service.ReceiveAsync(Order("S903", quantity: 0), Mara, StatusUrl), 400, "quantity must be at least 1");

await Check("A body that is cut off is refused with a controlled message",
    () => service.ReceiveAsync("{\"submissionKey\": \"S904\", \"items\": [", Mara, StatusUrl), 400, "not valid JSON");

await Check("A caller signed in as C3110 cannot place an order as C2207",
    () => service.ReceiveAsync(Order("S905"), "C3110", StatusUrl), 403, "does not match");

Console.WriteLine(failures == 0 ? "All scenarios behaved as the book describes." : $"{failures} scenario(s) did not behave as described.");
return failures == 0 ? 0 : 1;
