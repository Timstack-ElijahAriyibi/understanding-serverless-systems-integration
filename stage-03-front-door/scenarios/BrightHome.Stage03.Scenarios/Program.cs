// Chapter 3 scenarios: "A front door and a first function".
// The three test requests from the chapter, plus the authorization check,
// sent to the same validation logic that the ReceiveOrder Lambda uses.

using BrightHome.Orders;

const string Mara = "C2207";

string Order(int quantity = 1, string product = "LAMP01") => $$"""
{
  "submissionKey": "S900",
  "customerId": "C2207",
  "items": [ { "productCode": "{{product}}", "quantity": {{quantity}} } ],
  "deliveryAddress": { "line1": "14 Orchard Row", "city": "Columbus", "state": "OH", "zipCode": "43215-1204", "country": "US" },
  "paymentAuthorization": "PA311",
  "currency": "USD"
}
""";

int failures = 0;

void Check(string title, string? body, string? caller, int expectedStatus, string expectedInBody)
{
    var reply = ValidationService.Check(body, caller);
    bool ok = reply.StatusCode == expectedStatus && reply.Body.Contains(expectedInBody, StringComparison.Ordinal);
    if (!ok) failures++;
    Console.WriteLine($"{(ok ? "PASS" : "FAIL")}  {title}");
    Console.WriteLine($"      expected {expectedStatus} containing {expectedInBody}");
    Console.WriteLine($"      observed {reply.StatusCode} {reply.Body}");
    Console.WriteLine();
}

Console.WriteLine("Stage 3 scenarios (validation only; nothing is stored and no AWS calls are made)\n");

Check("Mara's order, quantity 1: validation passes and BrightHome works out the total",
    Order(), Mara, 200, "\"result\":\"Validation passed\",\"total\":\"31.22\"");
Check("Quantity 0 is refused with an explanation",
    Order(quantity: 0), Mara, 400, "quantity must be at least 1");
Check("A body that is cut off gets a controlled message, not an internal error",
    "{\"submissionKey\": \"S900\", \"items\": [", Mara, 400, "request body is not valid JSON");
Check("Quantity 6 breaks BrightHome's five-per-order rule",
    Order(quantity: 6), Mara, 400, "quantity must be at most 5");
Check("A discontinued product is refused (a business check, not a format check)",
    Order(product: "LAMP00"), Mara, 400, "is not on sale");
Check("A caller signed in as C3110 cannot order as C2207 (an authorization check)",
    Order(), "C3110", 403, "does not match");
Check("A caller who is not identified at all",
    Order(), null, 401, "not identified");

Console.WriteLine(failures == 0 ? "All scenarios behaved as the book describes." : $"{failures} scenario(s) did not behave as described.");
return failures == 0 ? 0 : 1;
