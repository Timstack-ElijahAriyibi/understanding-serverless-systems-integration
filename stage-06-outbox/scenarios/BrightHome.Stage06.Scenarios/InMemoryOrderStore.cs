using BrightHome.Orders;

namespace BrightHome.Stage06.Scenarios;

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

    public Task<bool> TryUpdateStatusAsync(string orderId, int expectedRevision, string newStatus,
        ReservationRecord? reservation, DateTimeOffset now, CancellationToken ct)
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
            return Task.FromResult(true);
        }
    }
}

/// <summary>A stand-in for the reserve-stock queue that the dispatcher publishes to.</summary>
public sealed class InMemoryPublisher : IEventPublisher
{
    public List<string> Messages { get; } = [];
    public bool FailNextPublish { get; set; }

    public Task PublishAsync(OrderEventMessage message, CancellationToken ct)
    {
        if (FailNextPublish) { FailNextPublish = false; throw new TimeoutException("simulated: the queue did not answer"); }
        Messages.Add(message.ToJson());
        return Task.CompletedTask;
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
