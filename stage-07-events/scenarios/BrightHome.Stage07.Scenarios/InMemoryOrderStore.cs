using BrightHome.Orders;

namespace BrightHome.Stage07.Scenarios;

/// <summary>
/// A stand-in for the DynamoDB table, kept in memory for these scenarios only.
/// A lock makes "check that neither item exists, then write both" one indivisible
/// step, which is the guarantee DynamoDB gives with a conditional transaction.
/// This lets us check BrightHome's own logic. It does NOT test DynamoDB itself.
/// </summary>
public sealed class InMemoryOrderStore : IOrderStore, IOutboxStore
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

    public Task<bool> TryTransitionAsync(string orderId, int expectedRevision, string newStatus,
        ReservationRecord? reservation, OutboxRecord outboxEvent, DateTimeOffset now, CancellationToken ct)
    {
        lock (_gate)
        {
            if (!_orders.TryGetValue(orderId, out var order) || order.Revision != expectedRevision)
                return Task.FromResult(false);
            _orders[orderId] = order with
            {
                Status = newStatus, UpdatedAt = now, Revision = expectedRevision + 1,
                Reservation = reservation ?? order.Reservation,
            };
            _outbox[outboxEvent.EventId] = outboxEvent;
            return Task.FromResult(true);
        }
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
public sealed class InMemoryWarehouse(TimeProvider clock) : IWarehouse
{
    private readonly Dictionary<string, int> _stock = new() { ["WH778"] = 140, ["WH780"] = 0 };
    private readonly Dictionary<string, ReservationResult> _byReference = [];
    private int _next = 500;

    public int Calls { get; private set; }
    public int Available(string sku) => _stock[sku];

    public Task<ReservationResult> ReserveAsync(ReservationRequest request, CancellationToken ct)
    {
        Calls++;
        if (_byReference.TryGetValue(request.ExternalReference, out var existing))
            return Task.FromResult(existing with { AlreadyExisted = true });
        if (request.Lines.Any(l => _stock.GetValueOrDefault(l.Sku) < l.Units))
            return Task.FromResult(new ReservationResult(ReservationOutcome.Unavailable, null, null, false));
        foreach (var l in request.Lines) _stock[l.Sku] -= l.Units;
        var result = new ReservationResult(ReservationOutcome.Reserved, "R" + (++_next),
            clock.GetUtcNow().AddMinutes(request.HoldMinutes), false);
        _byReference[request.ExternalReference] = result;
        return Task.FromResult(result);
    }
}

/// <summary>A clock fixed at 14:02:15 UTC (10:02:15 in Columbus) on a Tuesday, so outputs are predictable.</summary>
public sealed class StoryClock : TimeProvider
{
    public override DateTimeOffset GetUtcNow() => new(2026, 10, 13, 14, 2, 15, TimeSpan.Zero);
}
