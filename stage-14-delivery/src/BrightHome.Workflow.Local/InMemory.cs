using BrightHome.Orders;

namespace BrightHome.Workflow.Local;

/// <summary>
/// A stand-in for the DynamoDB table, kept in memory for these scenarios only.
/// A lock makes "check that neither item exists, then write both" one indivisible
/// step, which is the guarantee DynamoDB gives with a conditional transaction.
/// This lets us check BrightHome's own logic. It does NOT test DynamoDB itself.
/// </summary>
public sealed class InMemoryOrderStore : IOrderStore, IOutboxStore, IReceivedOrders
{
    private readonly Lock _gate = new();
    private readonly Dictionary<string, SubmissionRecord> _submissions = [];
    private readonly Dictionary<string, OrderRecord> _orders = [];
    private readonly Dictionary<string, OutboxRecord> _outbox = [];
    private long _counter;
    private long _events;

    /// <summary>When set, the next call to TryCreateAsync throws, as if the database were unreachable.</summary>
    public bool FailNextCreate { get; set; }

    /// <summary>Optional pause after taking a number, used to make two requests overlap.</summary>
    public Func<Task>? AfterNumberTaken { get; set; }

    public int OrderCount { get { lock (_gate) return _orders.Count; } }

    public async Task<long> NextOrderNumberAsync(CancellationToken ct)
    {
        long value;
        lock (_gate) value = ++_counter;
        if (AfterNumberTaken is not null) await AfterNumberTaken();
        return value;
    }

    public Task<long> NextEventNumberAsync(CancellationToken ct)
    {
        lock (_gate) return Task.FromResult(++_events);
    }

    public OutboxRecord Outbox(string eventId) { lock (_gate) return _outbox[eventId]; }

    public Task<IReadOnlyList<OutboxRecord>> GetPendingAsync(DateTimeOffset cutoff, int limit, CancellationToken ct)
    {
        lock (_gate)
            return Task.FromResult<IReadOnlyList<OutboxRecord>>(_outbox.Values
                .Where(e => e.PublishStatus == "Pending" && e.OccurredAt <= cutoff)
                .OrderBy(e => e.OccurredAt).Take(limit).ToList());
    }

    public Task<bool> TryMarkSentAsync(string eventId, DateTimeOffset now, CancellationToken ct)
    {
        lock (_gate)
        {
            if (!_outbox.TryGetValue(eventId, out var e) || e.PublishStatus != "Pending") return Task.FromResult(false);
            _outbox[eventId] = e with { PublishStatus = "Sent" };
            return Task.FromResult(true);
        }
    }

    public Task<CreateResult> TryCreateAsync(SubmissionRecord submission, OrderRecord order, OutboxRecord outbox, CancellationToken ct)
    {
        lock (_gate)
        {
            if (FailNextCreate)
            {
                FailNextCreate = false;
                throw new TimeoutException("simulated: the database did not answer");
            }
            // The condition: "only if neither item exists yet".
            if (_submissions.ContainsKey(submission.SubmissionKey) || _orders.ContainsKey(order.OrderId))
            {
                return Task.FromResult(CreateResult.SubmissionAlreadyExists);
            }
            _submissions[submission.SubmissionKey] = submission;
            _orders[order.OrderId] = order;
            _outbox[outbox.EventId] = outbox;
            return Task.FromResult(CreateResult.Created);
        }
    }

    public Task<SubmissionRecord?> GetSubmissionAsync(string key, CancellationToken ct)
    {
        lock (_gate) return Task.FromResult(_submissions.GetValueOrDefault(key));
    }

    public Task<OrderRecord?> GetOrderAsync(string orderId, CancellationToken ct)
    {
        lock (_gate) return Task.FromResult(_orders.GetValueOrDefault(orderId));
    }

    /// <summary>When set, runs inside the next transition (before it is applied) and then clears itself; used to imitate a crash.</summary>
    public Action<string>? BeforeNextTransition { get; set; }

    public Task<bool> TryTransitionAsync(string orderId, int expectedRevision, string newStatus,
        OrderChanges changes, IReadOnlyList<OutboxRecord> events, DateTimeOffset now, CancellationToken ct)
    {
        var hook = BeforeNextTransition;
        if (hook is not null) { BeforeNextTransition = null; hook(newStatus); }
        lock (_gate)
        {
            if (!_orders.TryGetValue(orderId, out var order) || order.Revision != expectedRevision)
                return Task.FromResult(false);
            _orders[orderId] = order with
            {
                Status = newStatus, UpdatedAt = now, Revision = expectedRevision + 1,
                Reservation = changes.Reservation ?? order.Reservation,
                PaymentCaptureId = changes.PaymentCaptureId ?? order.PaymentCaptureId,
                ShipmentId = changes.ShipmentId ?? order.ShipmentId,
                TrackingNumber = changes.TrackingNumber ?? order.TrackingNumber,
                HoldReason = changes.HoldReason ?? order.HoldReason,
            };
            foreach (var e in events) _outbox[e.EventId] = e;
            return Task.FromResult(true);
        }
    }

    public Task<IReadOnlyList<string>> StillReceivedSinceAsync(DateTimeOffset cutoff, CancellationToken ct)
    {
        lock (_gate) return Task.FromResult<IReadOnlyList<string>>(_orders.Values
            .Where(o => o.Status == "Received" && o.CreatedAt <= cutoff).Select(o => o.OrderId).OrderBy(x => x).ToList());
    }

    /// <summary>For scenarios: the types of the events written for an order, in the order they were numbered.</summary>
    public IReadOnlyList<string> EventTypesFor(string orderId)
    {
        lock (_gate) return _outbox.Values.Where(e => e.OrderId == orderId)
            .OrderBy(e => int.Parse(e.EventId[1..], System.Globalization.CultureInfo.InvariantCulture))
            .Select(e => e.EventType).ToList();
    }

    public IReadOnlyList<OutboxRecord> PendingNow() { lock (_gate) return _outbox.Values.Where(e => e.PublishStatus == "Pending").OrderBy(e => e.EventId).ToList(); }
}

/// <summary>
/// A stand-in for the EventBridge bus. Each rule has a pattern (here, a test on the event
/// type) and a target queue. Matching events are wrapped in an envelope shaped like
/// EventBridge's and copied to every matching queue.
/// </summary>
public sealed class InMemoryEventBus : IEventPublisher
{
    private readonly List<(string Name, Func<string, bool> Matches, List<string> Queue)> _rules = [];
    public HashSet<string> RejectEventIds { get; } = [];
    public string LastEnvelope { get; private set; } = "";

    public List<string> AddRule(string name, Func<string, bool> matches)
    {
        var queue = new List<string>();
        _rules.Add((name, matches, queue));
        return queue;
    }

    public Task<IReadOnlyList<bool>> PublishAsync(IReadOnlyList<OutboxRecord> batch, CancellationToken ct)
    {
        var results = new List<bool>();
        foreach (var item in batch)
        {
            if (RejectEventIds.Remove(item.EventId)) { results.Add(false); continue; } // a rejected entry
            var envelope = $$"""{"version":"0","id":"{{Guid.NewGuid()}}","detail-type":"{{item.EventType}}","source":"{{OrderEvents.Source}}","time":"{{item.OccurredAt:yyyy-MM-ddTHH:mm:ssZ}}","region":"us-east-2","resources":[],"detail":{{item.Detail}}}""";
            LastEnvelope = envelope;
            foreach (var rule in _rules.Where(r => r.Matches(item.EventType))) rule.Queue.Add(envelope);
            results.Add(true);
        }
        return Task.FromResult<IReadOnlyList<bool>>(results);
    }
}

public sealed class InMemoryCustomers : ICustomerDirectory
{
    public Task<string?> GetEmailAsync(string customerId, CancellationToken ct) =>
        Task.FromResult(customerId == "C2207" ? "mara@example.com" : null);
}

public sealed class InMemoryEmail : IEmailSender
{
    public List<string> Sent { get; } = [];
    public Task SendAsync(string to, string subject, string body, string reference, CancellationToken ct)
    {
        Sent.Add($"to {to}: {subject}");
        return Task.CompletedTask;
    }
}

public sealed class InMemoryNotificationLog : INotificationLog
{
    private readonly Dictionary<string, int> _last = [];
    public Task<int> GetLastRevisionAsync(string orderId, CancellationToken ct) => Task.FromResult(_last.GetValueOrDefault(orderId));
    public Task RecordAsync(string orderId, int revision, string eventId, CancellationToken ct)
    {
        if (revision > _last.GetValueOrDefault(orderId)) _last[orderId] = revision;
        return Task.CompletedTask;
    }
}

public sealed class InMemoryReporting : IReportingStore
{
    private readonly HashSet<string> _seen = [];
    public Dictionary<string, int> Counters { get; } = [];
    public Task<bool> TryCountOnceAsync(string eventId, IReadOnlyDictionary<string, int> increments, CancellationToken ct)
    {
        if (!_seen.Add(eventId)) return Task.FromResult(false);
        foreach (var (k, v) in increments) Counters[k] = Counters.GetValueOrDefault(k) + v;
        return Task.FromResult(true);
    }
}

/// <summary>A clock the scenarios can move forward, starting at 14:02:15 UTC (10:02:15 in Columbus) on the story's Tuesday.</summary>
public sealed class MovableClock : TimeProvider
{
    public DateTimeOffset Now { get; set; } = new(2026, 10, 13, 14, 2, 15, TimeSpan.Zero);
    public override DateTimeOffset GetUtcNow() => Now;
}

/// <summary>
/// A stand-in for the simulated warehouse, following the same contract: the same
/// external reference returns the existing reservation instead of taking more stock.
/// </summary>
public sealed class InMemoryWarehouse(TimeProvider clock) : IWarehouse, IReservationLedger
{
    private readonly Dictionary<string, int> _stock = new() { ["WH778"] = 140, ["WH780"] = 0 };
    private readonly Dictionary<string, ReservationResult> _byReference = [];
    private readonly Dictionary<string, ReservationResult> _byId = [];
    private int _next = 500;

    public int Calls { get; private set; }
    public int Available(string sku) => _stock[sku];
    public List<string> Shipments { get; } = [];
    public List<string> Releases { get; } = [];

    /// <summary>When greater than zero, the next calls fail as if the warehouse were down.</summary>
    public int UnavailableFor { get; set; }

    public void SetStock(string sku, int units) => _stock[sku] = units;

    /// <summary>For scenarios: does the warehouse hold a reservation under this reference? (the lookup in Chapter 9)</summary>
    public bool HasReservation(string externalReference) => _byReference.ContainsKey(externalReference);

    public Task<ReservationResult> ReserveAsync(ReservationRequest request, CancellationToken ct)
    {
        Calls++;
        if (UnavailableFor > 0) { UnavailableFor--; throw new WarehouseUnavailableException("simulated: the warehouse did not answer"); }
        if (_byReference.TryGetValue(request.ExternalReference, out var existing))
            return Task.FromResult(existing with { AlreadyExisted = true });
        if (request.Lines.Any(l => _stock.GetValueOrDefault(l.Sku) < l.Units))
            return Task.FromResult(new ReservationResult(ReservationOutcome.Unavailable, null, null, false));
        foreach (var l in request.Lines) _stock[l.Sku] -= l.Units;
        var result = new ReservationResult(ReservationOutcome.Reserved, "R" + (++_next),
            clock.GetUtcNow().AddMinutes(request.HoldMinutes), false);
        _byReference[request.ExternalReference] = result;
        _byId[result.ReservationId!] = result;
        return Task.FromResult(result);
    }

    /// <summary>The warehouse enforces its own rule: an expired reservation cannot be shipped.</summary>
    public Task<ShipmentAcceptance> RequestShipmentAsync(ShipmentRequest request, CancellationToken ct)
    {
        Calls++;
        if (UnavailableFor > 0) { UnavailableFor--; throw new WarehouseUnavailableException("simulated: the warehouse did not answer"); }
        if (Shipments.Contains(request.ExternalReference)) return Task.FromResult(new ShipmentAcceptance(ShipmentOutcome.Accepted));
        if (!_byId.TryGetValue(request.ReservationId, out var r) || r.ExpiresAt <= clock.GetUtcNow())
            return Task.FromResult(new ShipmentAcceptance(ShipmentOutcome.ReservationExpired));
        Shipments.Add(request.ExternalReference);
        _shippedIds[request.ReservationId] = request.ExternalReference;
        return Task.FromResult(new ShipmentAcceptance(ShipmentOutcome.Accepted));
    }

    private readonly Dictionary<string, string> _shippedIds = []; // reservation id -> shipment reference
    private readonly HashSet<string> _releasedIds = [];

    /// <summary>When true, ReleaseAsync appears to succeed but releases nothing: a silent failure for reconciliation to find.</summary>
    public bool LoseNextRelease { get; set; }

    public Task ReleaseAsync(string externalReference, string reservationId, CancellationToken ct)
    {
        if (LoseNextRelease) { LoseNextRelease = false; return Task.CompletedTask; }
        if (!Releases.Contains(externalReference)) Releases.Add(externalReference);
        _releasedIds.Add(reservationId);
        return Task.CompletedTask;
    }

    public Task<IReadOnlyList<WarehouseReservation>> ListAsync(CancellationToken ct) =>
        Task.FromResult<IReadOnlyList<WarehouseReservation>>(_byReference.Select(kv => new WarehouseReservation(
            kv.Key, kv.Value.ReservationId!, kv.Value.ExpiresAt!.Value, _shippedIds.ContainsKey(kv.Value.ReservationId!), _releasedIds.Contains(kv.Value.ReservationId!),
            _shippedIds.GetValueOrDefault(kv.Value.ReservationId!))).ToList());
}

/// <summary>
/// A stand-in for the payment provider, honoring the contract BrightHome confirmed: a
/// second capture with the same key returns the first result, and a capture can be
/// looked up by its key. Faults imitate the bad days in Chapter 9.
/// </summary>
public sealed class InMemoryPaymentProvider : IPaymentProvider
{
    private readonly Dictionary<string, PaymentResult> _captures = [];
    private int _next = 699;

    public int CaptureCalls { get; private set; }
    public List<string> Voids { get; } = [];
    public List<string> Refunds { get; } = [];

    /// <summary>The next capture succeeds at the provider, but its reply is lost (a timeout).</summary>
    public bool LoseNextReply { get; set; }
    /// <summary>The next lookup answers Unknown (the provider cannot say yet).</summary>
    public int LookupsUnknown { get; set; }
    public bool DeclineAll { get; set; }

    /// <summary>For scenarios: how many captures actually took money.</summary>
    public int MoneyTaken => _captures.Values.Count(c => c.Outcome == PaymentOutcome.Captured);

    public Task<PaymentResult> CaptureAsync(CaptureRequest request, CancellationToken ct)
    {
        CaptureCalls++;
        if (!_captures.TryGetValue(request.IdempotencyKey, out var result))
        {
            result = DeclineAll ? new PaymentResult(PaymentOutcome.Declined, null) : new PaymentResult(PaymentOutcome.Captured, "P" + (++_next));
            _captures[request.IdempotencyKey] = result;
        }
        if (LoseNextReply) { LoseNextReply = false; throw new PaymentTimeoutException("simulated: no reply from the provider"); }
        return Task.FromResult(result);
    }

    public Task<PaymentResult> LookupAsync(string idempotencyKey, CancellationToken ct)
    {
        if (LookupsUnknown > 0) { LookupsUnknown--; return Task.FromResult(new PaymentResult(PaymentOutcome.Unknown, null)); }
        return Task.FromResult(_captures.TryGetValue(idempotencyKey, out var r) ? r : new PaymentResult(PaymentOutcome.NotFound, null));
    }

    public Task VoidAuthorizationAsync(string idempotencyKey, string authorizationId, CancellationToken ct)
    {
        if (!Voids.Contains(idempotencyKey)) Voids.Add(idempotencyKey);
        return Task.CompletedTask;
    }

    public Task RefundAsync(string idempotencyKey, string captureId, long amountMinor, CancellationToken ct)
    {
        if (!Refunds.Contains(idempotencyKey)) Refunds.Add(idempotencyKey);
        return Task.CompletedTask;
    }
}

/// <summary>Dispatch notices, task tokens and operation records, kept in memory.</summary>
public sealed class InMemoryWorkflowRecords : IWorkflowRecords
{
    private readonly Dictionary<string, DispatchNotice> _notices = [];
    private readonly Dictionary<string, string> _tokens = [];
    private readonly Dictionary<string, AcceptedShipment> _shipments = [];

    public Task SaveAcceptedShipmentAsync(AcceptedShipment shipment, CancellationToken ct)
    {
        _shipments.TryAdd(shipment.ShipmentKey, shipment);
        return Task.CompletedTask;
    }

    public Task<AcceptedShipment?> GetAcceptedShipmentAsync(string shipmentKey, CancellationToken ct) =>
        Task.FromResult(_shipments.GetValueOrDefault(shipmentKey));
    private readonly Dictionary<string, OperationRecord> _operations = [];

    public Task<bool> TryRecordDispatchNoticeAsync(DispatchNotice notice, CancellationToken ct) =>
        Task.FromResult(_notices.TryAdd(notice.ShipmentKey, notice));
    public Task<DispatchNotice?> GetDispatchNoticeAsync(string shipmentKey, CancellationToken ct) =>
        Task.FromResult(_notices.GetValueOrDefault(shipmentKey));
    public Task MarkDispatchNoticeAppliedAsync(string shipmentKey, DateTimeOffset appliedAt, CancellationToken ct)
    {
        if (_notices.TryGetValue(shipmentKey, out var n) && n.AppliedAt is null) _notices[shipmentKey] = n with { AppliedAt = appliedAt };
        return Task.CompletedTask;
    }
    public Task SaveTaskTokenAsync(string shipmentKey, string taskToken, CancellationToken ct)
    {
        _tokens[shipmentKey] = taskToken;
        return Task.CompletedTask;
    }
    public Task<string?> GetTaskTokenAsync(string shipmentKey, CancellationToken ct) => Task.FromResult(_tokens.GetValueOrDefault(shipmentKey));
    public Task<bool> SaveOperationAsync(OperationRecord operation, CancellationToken ct)
    {
        lock (_operations)
        {
            if (_operations.TryGetValue(operation.OperationKey, out var current) && current.State is "Confirmed" or "Declined")
                return Task.FromResult(false); // a final state is never overwritten
            _operations[operation.OperationKey] = operation;
            return Task.FromResult(true);
        }
    }
    public Task<OperationRecord?> GetOperationAsync(string operationKey, CancellationToken ct) => Task.FromResult(_operations.GetValueOrDefault(operationKey));
}

/// <summary>A dead-letter queue and its source queue, as two lists.</summary>
public sealed class InMemoryDeadLetterQueue(List<string> deadLetters, List<string> source) : IDeadLetterQueue
{
    public Task<IReadOnlyList<(string Handle, string Body)>> PeekAsync(int max, CancellationToken ct) =>
        Task.FromResult<IReadOnlyList<(string, string)>>(deadLetters.Take(max).Select(b => (b, b)).ToList());

    public Task MoveBackAsync(string handle, string body, CancellationToken ct)
    {
        source.Add(body);
        deadLetters.Remove(handle);
        return Task.CompletedTask;
    }
}

/// <summary>Alerts, collected in a list.</summary>
public sealed class ListAlerts : IAlerts
{
    public List<string> Raised { get; } = [];
    public void Raise(string kind, string orderId, string detail) => Raised.Add($"{kind} {orderId}: {detail}");
}

/// <summary>A clock fixed at 14:02:15 UTC (10:02:15 in Columbus) on a Tuesday, so outputs are predictable.</summary>
public sealed class StoryClock : TimeProvider
{
    public override DateTimeOffset GetUtcNow() => new(2026, 10, 13, 14, 2, 15, TimeSpan.Zero);
}
