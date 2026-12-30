using Amazon.EventBridge;
using Amazon.EventBridge.Model;
using BrightHome.Orders;

namespace BrightHome.OrderFunctions;

/// <summary>
/// Publishes outbox items to the brighthome-orders event bus with PutEvents, up to ten at a
/// time. A request can partly succeed: each result entry matches the request entry in the
/// same position, and an entry with an error code was not accepted (Chapter 7,
/// "Publishing carefully"). Only accepted entries are reported as published.
/// </summary>
public sealed class EventBridgePublisher(IAmazonEventBridge events, string busName) : IEventPublisher
{
    public async Task<IReadOnlyList<bool>> PublishAsync(IReadOnlyList<OutboxRecord> batch, CancellationToken ct)
    {
        var response = await events.PutEventsAsync(new PutEventsRequest
        {
            Entries = batch.Select(item => new PutEventsRequestEntry
            {
                EventBusName = busName,
                Source = OrderEvents.Source,
                DetailType = item.EventType,
                Detail = item.Detail,
                Time = item.OccurredAt.UtcDateTime,
            }).ToList(),
        }, ct);

        var entries = response.Entries ?? [];
        return batch.Select((_, i) => i < entries.Count && string.IsNullOrEmpty(entries[i].ErrorCode)).ToList();
    }
}
