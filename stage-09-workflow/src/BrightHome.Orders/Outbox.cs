using System.Text.Json;
using System.Text.Json.Serialization;

namespace BrightHome.Orders;

/// <summary>
/// An outbox item (Chapter 6): a piece of news that must be published, written in the
/// same transaction as the change it describes. Detail is the event's content as JSON,
/// fixed at the moment of the change (Chapter 7, "How much to put in an event").
/// </summary>
public sealed record OutboxRecord(
    string EventId,
    string EventType,
    string OrderId,
    int OrderRevision,
    string SchemaVersion,
    DateTimeOffset OccurredAt,
    string Detail,
    string PublishStatus = "Pending");

public sealed record EventLine(string ProductCode, int Quantity);

/// <summary>
/// The content of every order event (Chapter 7, "An event bus"): references, products,
/// quantities and the total, but no name, email address or delivery address.
/// </summary>
public sealed record OrderEventDetail(
    string EventId, string SchemaVersion, string OrderId, int OrderRevision,
    string CustomerId, IReadOnlyList<EventLine> Items, string Total, string Currency);

/// <summary>What a subscriber receives: the detail, plus the type and time from the envelope.</summary>
public sealed record OrderEventMessage(string EventType, DateTimeOffset OccurredAt, OrderEventDetail Detail)
{
    /// <summary>Set by EventBridge on an event replayed from an archive ("replay-name"); null for new events.</summary>
    public string? ReplayName { get; init; }

    public string EventId => Detail.EventId;
    public string OrderId => Detail.OrderId;
    public int OrderRevision => Detail.OrderRevision;
}

/// <summary>Creating and reading order events.</summary>
public static class OrderEvents
{
    public const string Source = "brighthome.orders";
    public const string SchemaVersion = "1";

    internal static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web)
    {
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    };

    /// <summary>The outbox item for a change that has just been made to <paramref name="order"/>.</summary>
    public static OutboxRecord For(string eventId, string eventType, OrderRecord order, DateTimeOffset now)
    {
        var detail = new OrderEventDetail(eventId, SchemaVersion, order.OrderId, order.Revision, order.CustomerId,
            order.Items.Select(i => new EventLine(i.ProductCode, i.Quantity)).ToList(), Pricing.Format(order.Total), order.Currency);
        return new OutboxRecord(eventId, eventType, order.OrderId, order.Revision, SchemaVersion, now,
            JsonSerializer.Serialize(detail, Json));
    }

    public static OrderEventMessage ToMessage(OutboxRecord r) =>
        new(r.EventType, r.OccurredAt, JsonSerializer.Deserialize<OrderEventDetail>(r.Detail, Json)!);

    /// <summary>
    /// Reads an event as a subscriber's queue delivers it: the EventBridge envelope, with
    /// "detail-type", "time" and "detail" (Chapter 7). The envelope's own "id" is ignored;
    /// repeats are recognized by detail.eventId, which never changes.
    /// </summary>
    /// <exception cref="PermanentWorkException">The text is not a readable order event.</exception>
    public static OrderEventMessage Parse(string json)
    {
        try
        {
            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;
            if (!root.TryGetProperty("detail", out var detailElement) || !root.TryGetProperty("detail-type", out var type))
                throw new PermanentWorkException("message is not an event envelope");
            var detail = detailElement.Deserialize<OrderEventDetail>(Json);
            if (detail is not { EventId.Length: > 0, OrderId.Length: > 0 })
                throw new PermanentWorkException("event has no eventId or orderId");
            var time = root.TryGetProperty("time", out var t) ? t.GetDateTimeOffset() : DateTimeOffset.MinValue;
            var replay = root.TryGetProperty("replay-name", out var r) ? r.GetString() : null;
            return new OrderEventMessage(type.GetString()!, time, detail) { ReplayName = replay };
        }
        catch (JsonException) { throw new PermanentWorkException("message is not valid JSON"); }
        catch (FormatException) { throw new PermanentWorkException("event time is not readable"); }
    }
}

/// <summary>
/// Where the dispatcher publishes news: since Stage 7, the brighthome-orders event bus.
/// A batch can partly succeed; the result says, for each item in order, whether it was accepted.
/// </summary>
public interface IEventPublisher
{
    Task<IReadOnlyList<bool>> PublishAsync(IReadOnlyList<OutboxRecord> batch, CancellationToken ct);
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
/// The dispatcher (Chapter 6, "Publishing and marking"; Chapter 7, "Publishing carefully").
/// It publishes pending items in batches of up to ten, then marks Sent only the items the
/// bus accepted. A rejected item stays Pending and is published again later, with the same
/// event identity. News is never lost; it may occasionally be sent twice.
/// </summary>
public sealed class Dispatcher(IOutboxStore outbox, IEventPublisher publisher, TimeProvider clock)
{
    public const int MaxBatch = 10;

    /// <summary>TEACHING HOOK: runs after publishing and before marking. Null in normal use.</summary>
    public Func<string, Task>? AfterPublish { get; init; }

    public async Task<DispatchResult> DispatchAsync(IEnumerable<OutboxRecord> items, CancellationToken ct = default)
    {
        int published = 0, alreadyMarked = 0;
        var failed = new List<string>();
        var pending = items.Where(i => i.PublishStatus == "Pending").ToList();
        alreadyMarked += items.Count() - pending.Count;

        foreach (var batch in pending.Chunk(MaxBatch))
        {
            IReadOnlyList<bool> accepted;
            try { accepted = await publisher.PublishAsync(batch, ct); }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                failed.AddRange(batch.Select(b => b.EventId));
                continue;
            }

            for (int i = 0; i < batch.Length; i++)
            {
                if (!accepted[i]) { failed.Add(batch[i].EventId); continue; } // stays Pending
                try
                {
                    if (AfterPublish is not null) await AfterPublish(batch[i].EventId);
                    if (await outbox.TryMarkSentAsync(batch[i].EventId, clock.GetUtcNow(), ct)) published++;
                    else alreadyMarked++;
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    failed.Add(batch[i].EventId);
                }
            }
        }
        return new DispatchResult(published, alreadyMarked, failed);
    }
}

/// <summary>
/// The safety net (Chapter 6): every five minutes, publish anything still Pending after
/// five minutes, whatever happened to its stream record.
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
