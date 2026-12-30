using System.Text.Json;
using Amazon.Lambda.APIGatewayEvents;
using Amazon.Lambda.DynamoDBEvents;
using Amazon.Lambda.SQSEvents;
using Amazon.Lambda.TestUtilities;
using BrightHome.OrderFunctions;
using BrightHome.Orders;
using BrightHome.Workflow.Local;

namespace BrightHome.OrderFunctions.Tests;

/// <summary>
/// Runs the real Lambda handlers with API Gateway, SQS and DynamoDB stream events,
/// using in-memory stand-ins for DynamoDB, the queue and the warehouse.
/// </summary>
public class HandlerTests
{
    private const string Order = """
    { "submissionKey": "S900", "customerId": "C2207",
      "items": [ { "productCode": "LAMP01", "quantity": 1 } ],
      "deliveryAddress": { "line1": "14 Orchard Row", "city": "Columbus", "state": "OH", "zipCode": "43215-1204", "country": "US" },
      "paymentAuthorization": "PA311", "currency": "USD" }
    """;

    private static APIGatewayHttpApiV2ProxyRequest Post(string body) => new()
    {
        Body = body,
        Headers = new Dictionary<string, string> { ["x-demo-customer-id"] = "C2207" },
        RequestContext = new APIGatewayHttpApiV2ProxyRequest.ProxyRequestContext { DomainName = "abc123.execute-api.us-east-2.amazonaws.com" },
    };

    private static (Functions, MemoryStore, ListPublisher) New()
    {
        var store = new MemoryStore();
        var publisher = new ListPublisher();
        return (new Functions(store, publisher), store, publisher);
    }

    /// <summary>Builds the stream record DynamoDB would emit when OUTBOX#E100 is inserted.</summary>
    private static DynamoDBEvent StreamInsert(OutboxRecord e, string sequence) => new()
    {
        Records =
        [
            new DynamoDBEvent.DynamodbStreamRecord
            {
                EventName = "INSERT",
                Dynamodb = new DynamoDBEvent.StreamRecord
                {
                    SequenceNumber = sequence,
                    NewImage = new Dictionary<string, DynamoDBEvent.AttributeValue>
                    {
                        ["pk"] = new() { S = "OUTBOX#" + e.EventId },
                        ["eventId"] = new() { S = e.EventId },
                        ["eventType"] = new() { S = e.EventType },
                        ["orderId"] = new() { S = e.OrderId },
                        ["orderRevision"] = new() { N = e.OrderRevision.ToString() },
                        ["schemaVersion"] = new() { S = e.SchemaVersion },
                        ["occurredAt"] = new() { S = e.OccurredAt.ToString("O") },
                        ["detail"] = new() { S = e.Detail },
                        ["publishStatus"] = new() { S = "Pending" },
                    },
                },
            },
        ],
    };

    [Fact]
    public async Task ReceiveOrder_records_an_outbox_item_and_sends_nothing()
    {
        var (functions, store, publisher) = New();
        var response = await functions.ReceiveOrder(Post(Order), new TestLambdaContext());
        Assert.Equal(202, response.StatusCode);
        Assert.Equal("Pending", store.Outbox["E100"].PublishStatus);
        Assert.Empty(publisher.Sent);
    }

    [Fact]
    public async Task DispatchOutbox_publishes_the_inserted_item_and_marks_it_sent()
    {
        var (functions, store, publisher) = New();
        await functions.ReceiveOrder(Post(Order), new TestLambdaContext());

        var response = await functions.DispatchOutbox(StreamInsert(store.Outbox["E100"], "seq-1"), new TestLambdaContext());

        Assert.Empty(response.BatchItemFailures);
        var sent = Assert.Single(publisher.Sent);
        Assert.Contains("\"eventId\":\"E100\"", sent);
        Assert.Contains("\"detail-type\":\"OrderReceived\"", sent);
        Assert.Equal("Sent", store.Outbox["E100"].PublishStatus);
    }

    [Fact]
    public async Task DispatchOutbox_reports_the_sequence_number_when_publishing_fails()
    {
        var (functions, store, publisher) = New();
        await functions.ReceiveOrder(Post(Order), new TestLambdaContext());
        publisher.Fail = true;

        var response = await functions.DispatchOutbox(StreamInsert(store.Outbox["E100"], "seq-7"), new TestLambdaContext());

        Assert.Equal("seq-7", Assert.Single(response.BatchItemFailures).ItemIdentifier);
        Assert.Equal("Pending", store.Outbox["E100"].PublishStatus);
    }

    [Fact]
    public async Task SweepOutbox_ignores_fresh_items()
    {
        var (functions, store, publisher) = New();
        await functions.ReceiveOrder(Post(Order), new TestLambdaContext()); // occurred just now
        var summary = await functions.SweepOutbox(new MemoryStream(), new TestLambdaContext());
        Assert.Contains("published=0", summary);
        Assert.Empty(publisher.Sent);
    }

    [Fact]
    public async Task OrderCoordinator_starts_one_workflow_and_reports_only_failures()
    {
        var store = new MemoryStore();
        var publisher = new ListPublisher();
        var starter = new CountingStarter();
        var functions = new Functions(store, publisher, coordinator: new OrderCoordinator(store, starter, new ListAlerts()));
        await functions.ReceiveOrder(Post(Order), new TestLambdaContext());
        await functions.DispatchOutbox(StreamInsert(store.Outbox["E100"], "seq-1"), new TestLambdaContext());

        var batch = new SQSEvent
        {
            Records =
            [
                new() { MessageId = "m1", Body = publisher.Sent[0] },
                new() { MessageId = "m2", Body = "not json" },
                new() { MessageId = "m3", Body = publisher.Sent[0] }, // a duplicate copy
            ],
        };
        var response = await functions.OrderCoordinator(batch, new TestLambdaContext());

        Assert.Equal("m2", Assert.Single(response.BatchItemFailures).ItemIdentifier);
        // Both copies asked for the same name and input; Step Functions keeps one execution.
        Assert.Equal(["order-BH1042", "order-BH1042"], starter.Names);
        Assert.Single(starter.Inputs.Distinct());
        Assert.Equal("Received", store.Orders["BH1042"].Status); // the workflow, not the coordinator, changes the order
    }

    [Fact]
    public async Task Workflow_task_results_use_the_names_the_state_machine_reads()
    {
        var (functions, store, _) = NewWithWorkflow(out _);
        await functions.ReceiveOrder(Post(Order), new TestLambdaContext());

        var result = await functions.WarehouseReserve(new OrderTaskInput("BH1042"), new TestLambdaContext());
        using var output = new MemoryStream();
        new Amazon.Lambda.Serialization.SystemTextJson.CamelCaseLambdaJsonSerializer().Serialize(result, output);
        var json = JsonDocument.Parse(output.ToArray()).RootElement;

        Assert.Equal("Reserved", json.GetProperty("outcome").GetString());   // $.reservation.Payload.outcome
        Assert.Equal("R501", json.GetProperty("reservationId").GetString()); // $.reservation.Payload.reservationId
        Assert.Equal("Received", store.Orders["BH1042"].Status);             // reserving does not record; RecordStockReserved does
    }

    [Fact]
    public async Task DispatchNotice_records_first_then_recognizes_a_duplicate_and_rejects_a_bad_body()
    {
        var (functions, store, _) = NewWithWorkflow(out var records);
        await functions.ReceiveOrder(Post(Order), new TestLambdaContext());
        var notice = """{ "shipmentKey": "BH1042-SHIP-1", "orderId": "BH1042", "shipmentId": "SH800", "trackingNumber": "TRK-55102" }""";
        // The warehouse has not accepted shipment BH1042-SHIP-1: rejected, not recorded.
        var tooSoon = await functions.DispatchNotice(Post(notice), new TestLambdaContext());
        Assert.Equal(404, tooSoon.StatusCode);
        Assert.Null(await records.GetDispatchNoticeAsync("BH1042-SHIP-1", default));
        store.Orders["BH1042"] = store.Orders["BH1042"] with { Status = "PaymentConfirmed", Revision = 3 };
        await records.SaveAcceptedShipmentAsync(new AcceptedShipment("BH1042-SHIP-1", "BH1042", "R501", DateTimeOffset.UtcNow), default); // what RequestShipment records
        // The right order, but a shipment attempt the warehouse never accepted: still rejected.
        var otherAttempt = await functions.DispatchNotice(Post(notice.Replace("BH1042-SHIP-1", "BH1042-SHIP-2")), new TestLambdaContext());
        Assert.Equal(404, otherAttempt.StatusCode);
        Assert.Null(await records.GetDispatchNoticeAsync("BH1042-SHIP-2", default));

        var first = await functions.DispatchNotice(Post(notice), new TestLambdaContext());
        var second = await functions.DispatchNotice(Post(notice), new TestLambdaContext());
        var bad = await functions.DispatchNotice(Post("""{ "orderId": "BH1042" }"""), new TestLambdaContext());

        Assert.Equal((200, """{"outcome":"RecordedEarly"}"""), (first.StatusCode, first.Body)); // no workflow waiting yet
        Assert.Equal((200, """{"outcome":"Duplicate"}"""), (second.StatusCode, second.Body));
        Assert.Equal(400, bad.StatusCode);
        Assert.NotNull(await records.GetDispatchNoticeAsync("BH1042-SHIP-1", default));
    }

    private static (Functions, MemoryStore, ListPublisher) NewWithWorkflow(out InMemoryWorkflowRecords records)
    {
        var store = new MemoryStore();
        var publisher = new ListPublisher();
        records = new InMemoryWorkflowRecords();
        var clock = new MovableClock();
        var tasks = new OrderWorkflowTasks(store, records, new InMemoryWarehouse(clock), new InMemoryPaymentProvider(),
            new CountingStarter(), new ListAlerts(), clock);
        return (new Functions(store, publisher, tasks), store, publisher);
    }

    /// <summary>Records each start; behaves like Step Functions for a running execution.</summary>
    internal sealed class CountingStarter : IWorkflowStarter, ITaskCallbacks
    {
        public List<string> Names { get; } = [];
        public List<string> Inputs { get; } = [];
        public Task<StartResult> StartAsync(string name, string input, CancellationToken ct)
        {
            Names.Add(name); Inputs.Add(input);
            return Task.FromResult(Names.Count == 1 ? StartResult.Started : StartResult.AlreadyRunning);
        }
        public Task<string?> GetStatusAsync(string name, CancellationToken ct) => Task.FromResult<string?>("RUNNING");
        public Task<CallbackResult> SendSuccessAsync(string token, string output, CancellationToken ct) => Task.FromResult(CallbackResult.Delivered);
    }

    [Fact]
    public async Task NotifyCustomer_and_UpdateReporting_use_their_own_handlers()
    {
        var store = new MemoryStore();
        var publisher = new ListPublisher();
        var email = new RecordingEmail();
        var reportingStore = new CountingReporting();
        var functions = new Functions(store, publisher,
            notifier: new CustomerNotifier(new FixedCustomers(), email, new MemoryNotificationLog()), reporting: new ReportingWorker(reportingStore, TimeProvider.System));
        await functions.ReceiveOrder(Post(Order), new TestLambdaContext());
        await functions.DispatchOutbox(StreamInsert(store.Outbox["E100"], "seq-1"), new TestLambdaContext());
        var events = new SQSEvent { Records = [new() { MessageId = "m1", Body = publisher.Sent[0] }, new() { MessageId = "m2", Body = publisher.Sent[0] }] };

        Assert.Empty((await functions.NotifyCustomer(events, new TestLambdaContext())).BatchItemFailures);
        Assert.Empty((await functions.UpdateReporting(events, new TestLambdaContext())).BatchItemFailures);
        Assert.Equal("to mara@example.com: We have your order BH1042", Assert.Single(email.Sent)); // repeat ignored
        Assert.Equal(1, reportingStore.Counted);                                                  // counted once
    }

    internal sealed class FixedCustomers : ICustomerDirectory
    {
        public Task<string?> GetEmailAsync(string id, CancellationToken ct) => Task.FromResult<string?>("mara@example.com");
    }

    internal sealed class RecordingEmail : IEmailSender
    {
        public List<string> Sent { get; } = [];
        public Task SendAsync(string to, string subject, string body, string reference, CancellationToken ct) { Sent.Add($"to {to}: {subject}"); return Task.CompletedTask; }
    }

    internal sealed class MemoryNotificationLog : INotificationLog
    {
        private readonly Dictionary<string, int> _last = [];
        public Task<int> GetLastRevisionAsync(string id, CancellationToken ct) => Task.FromResult(_last.GetValueOrDefault(id));
        public Task RecordAsync(string id, int rev, string eventId, CancellationToken ct) { _last[id] = Math.Max(rev, _last.GetValueOrDefault(id)); return Task.CompletedTask; }
    }

    internal sealed class CountingReporting : IReportingStore
    {
        private readonly HashSet<string> _seen = [];
        public int Counted => _seen.Count;
        public Task<bool> TryCountOnceAsync(string eventId, IReadOnlyDictionary<string, int> increments, CancellationToken ct) => Task.FromResult(_seen.Add(eventId));
    }

    /// <summary>Records what would be published, wrapped in an EventBridge-shaped envelope.</summary>
    internal sealed class ListPublisher : IEventPublisher
    {
        public List<string> Sent { get; } = [];
        public bool Fail { get; set; }
        public Task<IReadOnlyList<bool>> PublishAsync(IReadOnlyList<OutboxRecord> batch, CancellationToken ct)
        {
            if (Fail) throw new TimeoutException("simulated");
            foreach (var e in batch)
                Sent.Add($$"""{"version":"0","id":"x","detail-type":"{{e.EventType}}","source":"brighthome.orders","time":"2026-10-13T14:02:15Z","detail":{{e.Detail}}}""");
            return Task.FromResult<IReadOnlyList<bool>>(batch.Select(_ => true).ToList());
        }
    }

    internal sealed class MemoryStore : Functions.IOrderAndOutboxStore
    {
        private readonly Dictionary<string, SubmissionRecord> _subs = [];
        public Dictionary<string, OrderRecord> Orders { get; } = [];
        public Dictionary<string, OutboxRecord> Outbox { get; } = [];
        private long _orders, _events;
        public Task<long> NextOrderNumberAsync(CancellationToken ct) => Task.FromResult(++_orders);
        public Task<long> NextEventNumberAsync(CancellationToken ct) => Task.FromResult(++_events);
        public Task<CreateResult> TryCreateAsync(SubmissionRecord s, OrderRecord o, OutboxRecord e, CancellationToken ct)
        {
            if (_subs.ContainsKey(s.SubmissionKey)) return Task.FromResult(CreateResult.SubmissionAlreadyExists);
            _subs[s.SubmissionKey] = s; Orders[o.OrderId] = o; Outbox[e.EventId] = e;
            return Task.FromResult(CreateResult.Created);
        }
        public Task<SubmissionRecord?> GetSubmissionAsync(string k, CancellationToken ct) => Task.FromResult(_subs.GetValueOrDefault(k));
        public Task<OrderRecord?> GetOrderAsync(string id, CancellationToken ct) => Task.FromResult(Orders.GetValueOrDefault(id));
        public Task<bool> TryTransitionAsync(string id, int rev, string status, OrderChanges c, IReadOnlyList<OutboxRecord> events, DateTimeOffset now, CancellationToken ct)
        {
            if (!Orders.TryGetValue(id, out var o) || o.Revision != rev) return Task.FromResult(false);
            Orders[id] = o with { Status = status, Revision = rev + 1, Reservation = c.Reservation ?? o.Reservation };
            foreach (var e in events) Outbox[e.EventId] = e;
            return Task.FromResult(true);
        }
        public Task<IReadOnlyList<OutboxRecord>> GetPendingAsync(DateTimeOffset cutoff, int limit, CancellationToken ct) =>
            Task.FromResult<IReadOnlyList<OutboxRecord>>(Outbox.Values.Where(e => e.PublishStatus == "Pending" && e.OccurredAt <= cutoff).ToList());
        public Task<bool> TryMarkSentAsync(string id, DateTimeOffset now, CancellationToken ct)
        {
            if (Outbox[id].PublishStatus != "Pending") return Task.FromResult(false);
            Outbox[id] = Outbox[id] with { PublishStatus = "Sent" };
            return Task.FromResult(true);
        }
    }
}
