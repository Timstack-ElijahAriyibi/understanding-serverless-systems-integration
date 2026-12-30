using System.Text.Json;

namespace BrightHome.Orders;

/// <summary>
/// An outbox item (Chapter 6): a piece of news that must be published, written in the
/// same transaction as the change it describes. E100 is created once, here, and every
/// publication of this news carries that same identity.
/// </summary>
public sealed record OutboxRecord(
    string EventId,
    string EventType,
    string OrderId,
    int OrderRevision,
    string SchemaVersion,
    DateTimeOffset OccurredAt,
    string PublishStatus = "Pending");

/// <summary>
/// The message the dispatcher publishes for an outbox item. It points at the order and
/// says which version of the order it describes; it carries no personal data.
/// </summary>
public sealed record OrderEventMessage(string EventId, string EventType, string OrderId, int OrderRevision, string SchemaVersion, DateTimeOffset OccurredAt)
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    public static OrderEventMessage From(OutboxRecord r) =>
        new(r.EventId, r.EventType, r.OrderId, r.OrderRevision, r.SchemaVersion, r.OccurredAt);

    public string ToJson() => JsonSerializer.Serialize(this, Json);

    /// <exception cref="PermanentWorkException">The text is not a readable event message.</exception>
    public static OrderEventMessage Parse(string json)
    {
        try
        {
            var m = JsonSerializer.Deserialize<OrderEventMessage>(json, Json);
            return m is { OrderId.Length: > 0, EventId.Length: > 0 } ? m : throw new PermanentWorkException("message has no orderId or eventId");
        }
        catch (JsonException) { throw new PermanentWorkException("message is not valid JSON"); }
    }
}

/// <summary>Where the dispatcher sends news. In this stage, the reserve-stock queue; in Stage 7, an event bus.</summary>
public interface IEventPublisher
{
    Task PublishAsync(OrderEventMessage message, CancellationToken ct);
}

/// <summary>What the dispatcher needs from the Orders table.</summary>
public interface IOutboxStore
{
    /// <summary>Pending items whose news occurred at or before <paramref name="cutoff"/>, oldest first.</summary>
    Task<IReadOnlyList<OutboxRecord>> GetPendingAsync(DateTimeOffset cutoff, int limit, CancellationToken ct);

    /// <summary>Marks an item Sent, only if it is still Pending. Returns false if it was already marked.</summary>
    Task<bool> TryMarkSentAsync(string eventId, DateTimeOffset now, CancellationToken ct);
}

public sealed record DispatchResult(int Published, int AlreadyMarked, IReadOnlyList<string> Failed);

/// <summary>
/// The dispatcher (Chapter 6, "Publishing and marking"). For each pending item it
/// publishes the news, then marks the item Sent. A crash between the two leaves the item
/// Pending, so it is published again later with the SAME event identity; receivers
/// recognize the repeat. News is never lost; it may occasionally be sent twice.
/// </summary>
public sealed class Dispatcher(IOutboxStore outbox, IEventPublisher publisher, TimeProvider clock)
{
    /// <summary>TEACHING HOOK: runs after publishing and before marking. Null in normal use.</summary>
    public Func<string, Task>? AfterPublish { get; init; }

    public async Task<DispatchResult> DispatchAsync(IEnumerable<OutboxRecord> items, CancellationToken ct = default)
    {
        int published = 0, alreadyMarked = 0;
        var failed = new List<string>();
        foreach (var item in items)
        {
            if (item.PublishStatus != "Pending") { alreadyMarked++; continue; }
            try
            {
                await publisher.PublishAsync(OrderEventMessage.From(item), ct);
                if (AfterPublish is not null) await AfterPublish(item.EventId);
                if (await outbox.TryMarkSentAsync(item.EventId, clock.GetUtcNow(), ct)) published++;
                else alreadyMarked++; // another copy of the dispatcher, or the sweep, got there first
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failed.Add(item.EventId); // stays Pending; the stream retry or the sweep tries again
            }
        }
        return new DispatchResult(published, alreadyMarked, failed);
    }
}

/// <summary>
/// The safety net (Chapter 6, "How the dispatcher finds pending news"). Runs every five
/// minutes and publishes anything still Pending after five minutes, whatever happened to
/// its stream record.
/// </summary>
public sealed class OutboxSweep(IOutboxStore outbox, Dispatcher dispatcher, TimeProvider clock)
{
    public static readonly TimeSpan MinimumAge = TimeSpan.FromMinutes(5);

    public async Task<DispatchResult> RunAsync(CancellationToken ct = default)
    {
        var pending = await outbox.GetPendingAsync(clock.GetUtcNow() - MinimumAge, limit: 100, ct);
        return await dispatcher.DispatchAsync(pending, ct);
    }
}
