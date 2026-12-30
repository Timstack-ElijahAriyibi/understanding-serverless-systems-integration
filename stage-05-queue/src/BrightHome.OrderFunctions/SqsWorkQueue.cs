using System.Text.Json;
using Amazon.SQS;
using Amazon.SQS.Model;
using BrightHome.Orders;

namespace BrightHome.OrderFunctions;

/// <summary>Puts reserve-stock messages on the SQS queue.</summary>
public sealed class SqsWorkQueue(IAmazonSQS sqs, string queueUrl) : IWorkQueue
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    public Task SendReserveStockAsync(ReserveStockMessage message, CancellationToken ct) =>
        sqs.SendMessageAsync(new SendMessageRequest
        {
            QueueUrl = queueUrl,
            MessageBody = JsonSerializer.Serialize(message, Json),
        }, ct);
}
