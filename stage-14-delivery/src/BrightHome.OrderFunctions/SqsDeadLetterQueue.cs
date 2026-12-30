using Amazon.SQS;
using Amazon.SQS.Model;
using BrightHome.Orders;

namespace BrightHome.OrderFunctions;

/// <summary>A dead-letter queue and its source queue, for redriving with checks (Chapter 13).</summary>
public sealed class SqsDeadLetterQueue(IAmazonSQS sqs, string deadLetterQueueUrl, string sourceQueueUrl) : IDeadLetterQueue
{
    public async Task<IReadOnlyList<(string Handle, string Body)>> PeekAsync(int max, CancellationToken ct)
    {
        var found = new List<(string, string)>();
        while (found.Count < max)
        {
            // Received messages stay hidden for the visibility timeout; anything not moved back
            // reappears in the dead-letter queue afterward, unchanged.
            var response = await sqs.ReceiveMessageAsync(new ReceiveMessageRequest
            {
                QueueUrl = deadLetterQueueUrl,
                MaxNumberOfMessages = Math.Min(10, max - found.Count),
                VisibilityTimeout = 60,
                WaitTimeSeconds = 1,
            }, ct);
            if (response.Messages is not { Count: > 0 } messages) break;
            found.AddRange(messages.Select(m => (m.ReceiptHandle, m.Body)));
        }
        return found;
    }

    public async Task MoveBackAsync(string handle, string body, CancellationToken ct)
    {
        // Send first, then delete: a crash in between leaves a duplicate, which the
        // coordinator already handles, never a lost message.
        await sqs.SendMessageAsync(new SendMessageRequest { QueueUrl = sourceQueueUrl, MessageBody = body }, ct);
        await sqs.DeleteMessageAsync(new DeleteMessageRequest { QueueUrl = deadLetterQueueUrl, ReceiptHandle = handle }, ct);
    }
}
