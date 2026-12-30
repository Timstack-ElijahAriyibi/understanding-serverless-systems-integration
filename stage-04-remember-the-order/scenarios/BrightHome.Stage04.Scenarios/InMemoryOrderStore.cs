using BrightHome.Orders;

namespace BrightHome.Stage04.Scenarios;

/// <summary>
/// A stand-in for the DynamoDB table, kept in memory for these scenarios only.
/// A lock makes "check that neither item exists, then write both" one indivisible
/// step, which is the guarantee DynamoDB gives with a conditional transaction.
/// This lets us check BrightHome's own logic. It does NOT test DynamoDB itself.
/// </summary>
public sealed class InMemoryOrderStore : IOrderStore
{
    private readonly Lock _gate = new();
    private readonly Dictionary<string, SubmissionRecord> _submissions = [];
    private readonly Dictionary<string, OrderRecord> _orders = [];
    private long _counter;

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

    public Task<CreateResult> TryCreateAsync(SubmissionRecord submission, OrderRecord order, CancellationToken ct)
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
}

/// <summary>A clock fixed at 14:02:15 UTC (10:02:15 in Columbus) on a Tuesday, so outputs are predictable.</summary>
public sealed class StoryClock : TimeProvider
{
    public override DateTimeOffset GetUtcNow() => new(2026, 10, 13, 14, 2, 15, TimeSpan.Zero);
}
