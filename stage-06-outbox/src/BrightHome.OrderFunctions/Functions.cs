using System.Text;
using Amazon.DynamoDBv2;
using Amazon.Lambda.APIGatewayEvents;
using Amazon.Lambda.Core;
using Amazon.Lambda.DynamoDBEvents;
using Amazon.Lambda.Serialization.SystemTextJson;
using Amazon.Lambda.SQSEvents;
using Amazon.SQS;
using BrightHome.Orders;

[assembly: LambdaSerializer(typeof(DefaultLambdaJsonSerializer))]

namespace BrightHome.OrderFunctions;

/// <summary>
/// Lambda handlers for the Chapter 6 design:
///   ReceiveOrder   POST /orders: records the order, its submission and its outbox item together
///   GetOrder       GET /orders/{orderId}
///   DispatchOutbox reads the Orders table's change stream and publishes new outbox items
///   SweepOutbox    runs every five minutes and publishes anything still pending after five minutes
///   ReserveStock   reads the reserve-stock queue and asks the warehouse to reserve stock
/// Each handler is a thin wrapper around logic in BrightHome.Orders.
/// </summary>
public class Functions
{
    /// <summary>
    /// TEACHING STAND-IN, NOT AUTHENTICATION. The caller says which customer they are
    /// in this header. The API itself is protected by AWS IAM, so only someone with your
    /// AWS credentials can call it. The Chapter 11 stage replaces this with real sign-in.
    /// </summary>
    public const string DemoCustomerHeader = "x-demo-customer-id";

    // AWS clients are created once per execution environment and reused while it stays
    // warm. Nothing about orders is kept in memory: orders live in DynamoDB.
    private static readonly Lazy<IAmazonDynamoDB> Dynamo = new(() => new AmazonDynamoDBClient());
    private static readonly Lazy<IAmazonSQS> Sqs = new(() => new AmazonSQSClient());

    private readonly OrderService _service;
    private readonly ReserveStockWorker _worker;
    private readonly Dispatcher _dispatcher;
    private readonly OutboxSweep _sweep;

    public Functions()
    {
        var store = new DynamoOrderStore(Dynamo.Value, Env("ORDERS_TABLE"));
        var warehouse = new DynamoWarehouseSimulator(Dynamo.Value, Env("PARTNER_SIM_TABLE"), TimeProvider.System);
        var publisher = new SqsEventPublisher(Sqs.Value, Env("RESERVE_STOCK_QUEUE_URL"));

        // Optional teaching faults (see README), each firing once per order or event:
        //   crash-after-reserve-once  the worker crashes after the warehouse reserved
        //   crash-after-publish-once  the dispatcher crashes after publishing, before marking Sent
        var fault = Environment.GetEnvironmentVariable("FAULT_INJECTION");
        Func<string, Task>? Crash(string name) => fault != name ? null : async id =>
        {
            if (await warehouse.TryClaimFaultAsync(id, CancellationToken.None))
                throw new InvalidOperationException($"simulated {name} for {id}");
        };

        _service = new OrderService(store, TimeProvider.System);
        _worker = new ReserveStockWorker(store, warehouse, TimeProvider.System) { AfterWarehouseAnswered = Crash("crash-after-reserve-once") };
        _dispatcher = new Dispatcher(store, publisher, TimeProvider.System) { AfterPublish = Crash("crash-after-publish-once") };
        _sweep = new OutboxSweep(store, _dispatcher, TimeProvider.System);
    }

    /// <summary>For tests: supply your own store, publisher and warehouse.</summary>
    public Functions(IOrderAndOutboxStore store, IEventPublisher publisher, IWarehouse warehouse)
    {
        _service = new OrderService(store, TimeProvider.System);
        _worker = new ReserveStockWorker(store, warehouse, TimeProvider.System);
        _dispatcher = new Dispatcher(store, publisher, TimeProvider.System);
        _sweep = new OutboxSweep(store, _dispatcher, TimeProvider.System);
    }

    /// <summary>A store that is both the order store and the outbox, for tests.</summary>
    public interface IOrderAndOutboxStore : IOrderStore, IOutboxStore;

    /// <summary>Handler for POST /orders.</summary>
    public async Task<APIGatewayHttpApiV2ProxyResponse> ReceiveOrder(APIGatewayHttpApiV2ProxyRequest request, ILambdaContext context)
    {
        string? body = request.Body;
        if (request.IsBase64Encoded && body is not null)
        {
            try { body = Encoding.UTF8.GetString(Convert.FromBase64String(body)); }
            catch (FormatException) { body = null; } // treated as an unreadable body: 400
        }

        var statusUrlBase = $"https://{request.RequestContext?.DomainName}/orders/";
        var reply = await _service.ReceiveAsync(body, Caller(request), statusUrlBase);
        context.Logger.LogInformation($"operation=receive-order status={reply.StatusCode} reply={reply.Body}");
        return ToResponse(reply);
    }

    /// <summary>Handler for GET /orders/{orderId}.</summary>
    public async Task<APIGatewayHttpApiV2ProxyResponse> GetOrder(APIGatewayHttpApiV2ProxyRequest request, ILambdaContext context)
    {
        var reply = await _service.GetStatusAsync(Lookup(request.PathParameters, "orderId"), Caller(request));
        context.Logger.LogInformation($"operation=get-order status={reply.StatusCode} reply={reply.Body}");
        return ToResponse(reply);
    }

    /// <summary>
    /// Handler for the reserve-stock queue. Each message is processed on its own, and
    /// only the messages that failed are reported back, so successful ones are deleted
    /// (partial batch responses, Chapter 5 "Batches and partial failure"). Failed
    /// messages become visible again after the visibility timeout and are retried;
    /// after five receives SQS moves them to the dead-letter queue.
    /// </summary>
    public async Task<SQSBatchResponse> ReserveStock(SQSEvent sqsEvent, ILambdaContext context)
    {
        var failures = new List<SQSBatchResponse.BatchItemFailure>();
        foreach (var record in sqsEvent.Records ?? [])
        {
            try
            {
                var outcome = await _worker.ProcessAsync(record.Body);
                context.Logger.LogInformation($"operation=reserve-stock messageId={record.MessageId} outcome={outcome}");
            }
            catch (Exception ex)
            {
                // Caught per message, so one failure never fails the whole batch.
                var kind = ex is PermanentWorkException ? "permanent" : "temporary";
                context.Logger.LogWarning($"operation=reserve-stock messageId={record.MessageId} failure={kind} reason={ex.Message}");
                failures.Add(new SQSBatchResponse.BatchItemFailure { ItemIdentifier = record.MessageId });
            }
        }
        return new SQSBatchResponse { BatchItemFailures = failures };
    }

    /// <summary>
    /// Handler for the Orders table's change stream. The event source mapping filters
    /// the stream so only newly inserted OUTBOX# items arrive here. If an item fails,
    /// its sequence number is reported, and Lambda retries from that record onward.
    /// </summary>
    public async Task<StreamsEventResponse> DispatchOutbox(DynamoDBEvent streamEvent, ILambdaContext context)
    {
        var response = new StreamsEventResponse { BatchItemFailures = [] };
        foreach (var record in streamEvent.Records ?? [])
        {
            var image = record.Dynamodb?.NewImage;
            if (image is null || !image.TryGetValue("pk", out var pk) || pk.S?.StartsWith("OUTBOX#") != true) continue;

            var item = DynamoOrderStore.FromOutboxItem(ToSdk(image));
            var result = await _dispatcher.DispatchAsync([item]);
            context.Logger.LogInformation($"operation=dispatch eventId={item.EventId} orderId={item.OrderId} published={result.Published} alreadyMarked={result.AlreadyMarked} failed={result.Failed.Count}");
            if (result.Failed.Count > 0)
            {
                response.BatchItemFailures.Add(new StreamsEventResponse.BatchItemFailure { ItemIdentifier = record.Dynamodb!.SequenceNumber });
                break; // later records are retried along with this one
            }
        }
        return response;
    }

    /// <summary>Handler for the five-minute schedule. The scheduled event's content is not needed.</summary>
    public async Task<string> SweepOutbox(Stream scheduledEvent, ILambdaContext context)
    {
        var result = await _sweep.RunAsync();
        var summary = $"operation=sweep-outbox published={result.Published} alreadyMarked={result.AlreadyMarked} failed={result.Failed.Count}";
        context.Logger.LogInformation(summary);
        return summary;
    }

    /// <summary>Stream records use their own attribute type; convert the parts outbox items use.</summary>
    internal static Dictionary<string, Amazon.DynamoDBv2.Model.AttributeValue> ToSdk(
        Dictionary<string, DynamoDBEvent.AttributeValue> image) =>
        image.ToDictionary(kv => kv.Key, kv => new Amazon.DynamoDBv2.Model.AttributeValue { S = kv.Value.S, N = kv.Value.N });

    private static string Env(string name) =>
        Environment.GetEnvironmentVariable(name) ?? throw new InvalidOperationException($"{name} is not set");

    // HTTP APIs pass header names in lower case.
    private static string? Caller(APIGatewayHttpApiV2ProxyRequest request) => Lookup(request.Headers, DemoCustomerHeader);

    private static string? Lookup(IDictionary<string, string>? values, string name) =>
        values is not null && values.TryGetValue(name, out var value) ? value : null;

    private static APIGatewayHttpApiV2ProxyResponse ToResponse(ApiReply reply) => new()
    {
        StatusCode = reply.StatusCode,
        Body = reply.Body,
        Headers = reply.Headers?.ToDictionary() ?? [],
    };
}
