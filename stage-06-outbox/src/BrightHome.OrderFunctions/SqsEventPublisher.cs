using Amazon.SQS;
using Amazon.SQS.Model;
using BrightHome.Orders;

namespace BrightHome.OrderFunctions;

/// <summary>
/// Publishes outbox news to the reserve-stock queue. With exactly one destination a
/// queue is enough (Chapter 6, "Where the dispatcher sends its messages"); Stage 7
/// replaces this with an event bus so several teams can subscribe.
/// </summary>
public sealed class SqsEventPublisher(IAmazonSQS sqs, string queueUrl) : IEventPublisher
{
    public Task PublishAsync(OrderEventMessage message, CancellationToken ct) =>
        sqs.SendMessageAsync(new SendMessageRequest { QueueUrl = queueUrl, MessageBody = message.ToJson() }, ct);
}
