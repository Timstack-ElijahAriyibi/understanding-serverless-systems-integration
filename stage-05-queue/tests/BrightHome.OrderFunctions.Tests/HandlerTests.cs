using System.Text.Json;
using Amazon.Lambda.APIGatewayEvents;
using Amazon.Lambda.TestUtilities;
using BrightHome.OrderFunctions;
using BrightHome.Orders;

namespace BrightHome.OrderFunctions.Tests;

/// <summary>
/// Runs the real Lambda handlers with API Gateway (HTTP API, payload 2.0) events,
/// using an in-memory store in place of DynamoDB. This checks the AWS-facing layer:
/// reading the event, the demonstration header, base64 bodies, and the response shape.
/// </summary>
public class HandlerTests
{
    private const string Order = """
    { "submissionKey": "S900", "customerId": "C2207",
      "items": [ { "productCode": "LAMP01", "quantity": 1 } ],
      "deliveryAddress": { "line1": "14 Orchard Row", "city": "Columbus", "state": "OH", "zipCode": "43215-1204", "country": "US" },
      "paymentAuthorization": "PA311", "currency": "USD" }
    """;

    private static APIGatewayHttpApiV2ProxyRequest Post(string body, string? customer = "C2207", bool base64 = false) => new()
    {
        RouteKey = "POST /orders",
        RawPath = "/orders",
        Body = base64 ? Convert.ToBase64String(System.Text.Encoding.UTF8.GetBytes(body)) : body,
        IsBase64Encoded = base64,
        Headers = customer is null ? new Dictionary<string, string>() : new Dictionary<string, string> { ["x-demo-customer-id"] = customer },
        RequestContext = new APIGatewayHttpApiV2ProxyRequest.ProxyRequestContext { DomainName = "abc123.execute-api.us-east-2.amazonaws.com" },
    };

    private static APIGatewayHttpApiV2ProxyRequest Get(string orderId, string customer) => new()
    {
        RouteKey = "GET /orders/{orderId}",
        PathParameters = new Dictionary<string, string> { ["orderId"] = orderId },
        Headers = new Dictionary<string, string> { ["x-demo-customer-id"] = customer },
    };

    [Fact]
    public async Task Post_returns_202_with_status_url_built_from_the_api_domain()
    {
        var functions = new Functions(new MemoryStore(), new NullQueue(), new NullWarehouse());
        var response = await functions.ReceiveOrder(Post(Order), new TestLambdaContext());

        Assert.Equal(202, response.StatusCode);
        Assert.Equal("application/json", response.Headers["content-type"]);
        using var body = JsonDocument.Parse(response.Body);
        Assert.Equal("BH1042", body.RootElement.GetProperty("orderId").GetString());
        Assert.Equal("https://abc123.execute-api.us-east-2.amazonaws.com/orders/BH1042",
            body.RootElement.GetProperty("statusUrl").GetString());
    }

    [Fact]
    public async Task Base64_encoded_body_is_decoded()
    {
        var response = await new Functions(new MemoryStore(), new NullQueue(), new NullWarehouse()).ReceiveOrder(Post(Order, base64: true), new TestLambdaContext());
        Assert.Equal(202, response.StatusCode);
    }

    [Fact]
    public async Task Missing_demo_header_is_401()
    {
        var response = await new Functions(new MemoryStore(), new NullQueue(), new NullWarehouse()).ReceiveOrder(Post(Order, customer: null), new TestLambdaContext());
        Assert.Equal(401, response.StatusCode);
    }

    [Fact]
    public async Task Retry_returns_the_same_order_and_get_respects_ownership()
    {
        var store = new MemoryStore();
        var functions = new Functions(store, new NullQueue(), new NullWarehouse());
        await functions.ReceiveOrder(Post(Order), new TestLambdaContext());
        var retry = await functions.ReceiveOrder(Post(Order), new TestLambdaContext());
        Assert.Contains("\"orderId\":\"BH1042\"", retry.Body);
        Assert.Equal(1, store.Orders);

        Assert.Equal(200, (await functions.GetOrder(Get("BH1042", "C2207"), new TestLambdaContext())).StatusCode);
        Assert.Equal(404, (await functions.GetOrder(Get("BH1042", "C3110"), new TestLambdaContext())).StatusCode);
    }

    private sealed class MemoryStore : IOrderStore
    {
        private readonly Dictionary<string, SubmissionRecord> _subs = [];
        private readonly Dictionary<string, OrderRecord> _orders = [];
        private long _n;
        public int Orders => _orders.Count;
        public Task<long> NextOrderNumberAsync(CancellationToken ct) => Task.FromResult(++_n);
        public Task<CreateResult> TryCreateAsync(SubmissionRecord s, OrderRecord o, CancellationToken ct)
        {
            if (_subs.ContainsKey(s.SubmissionKey)) return Task.FromResult(CreateResult.SubmissionAlreadyExists);
            _subs[s.SubmissionKey] = s; _orders[o.OrderId] = o;
            return Task.FromResult(CreateResult.Created);
        }
        public Task<SubmissionRecord?> GetSubmissionAsync(string k, CancellationToken ct) => Task.FromResult(_subs.GetValueOrDefault(k));
        public Task<OrderRecord?> GetOrderAsync(string id, CancellationToken ct) => Task.FromResult(_orders.GetValueOrDefault(id));
        public Task<bool> TryUpdateStatusAsync(string id, int rev, string status, ReservationRecord? r, DateTimeOffset now, CancellationToken ct)
        {
            if (!_orders.TryGetValue(id, out var o) || o.Revision != rev) return Task.FromResult(false);
            _orders[id] = o with { Status = status, Revision = rev + 1, Reservation = r };
            return Task.FromResult(true);
        }
    }

    internal sealed class NullQueue : IWorkQueue
    {
        public List<ReserveStockMessage> Sent { get; } = [];
        public Task SendReserveStockAsync(ReserveStockMessage m, CancellationToken ct) { Sent.Add(m); return Task.CompletedTask; }
    }

    internal sealed class NullWarehouse : IWarehouse
    {
        public Task<ReservationResult> ReserveAsync(ReservationRequest r, CancellationToken ct) =>
            Task.FromResult(new ReservationResult(ReservationOutcome.Reserved, "R501", DateTimeOffset.UtcNow.AddMinutes(30), false));
    }

    [Fact]
    public async Task ReserveStock_reports_only_the_failed_message()
    {
        var store = new MemoryStore();
        var queue = new NullQueue();
        var functions = new Functions(store, queue, new NullWarehouse());
        await functions.ReceiveOrder(Post(Order), new TestLambdaContext());
        var good = System.Text.Json.JsonSerializer.Serialize(queue.Sent[0], new System.Text.Json.JsonSerializerOptions(System.Text.Json.JsonSerializerDefaults.Web));

        var batch = new Amazon.Lambda.SQSEvents.SQSEvent
        {
            Records =
            [
                new() { MessageId = "m1", Body = good },
                new() { MessageId = "m2", Body = "{\"messageType\":\"ReserveStockRequested\",\"orderId\":\"BH9999\"}" },
                new() { MessageId = "m3", Body = "not json" },
                new() { MessageId = "m4", Body = good },
            ],
        };
        var response = await functions.ReserveStock(batch, new TestLambdaContext());

        Assert.Equal(["m2", "m3"], response.BatchItemFailures.Select(f => f.ItemIdentifier));
        Assert.Equal("StockReserved", (await store.GetOrderAsync("BH1042", default))!.Status);
    }
}
