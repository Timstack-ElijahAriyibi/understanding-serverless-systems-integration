using System.Text;
using Amazon.DynamoDBv2;
using Amazon.Lambda.APIGatewayEvents;
using Amazon.Lambda.Core;
using Amazon.Lambda.Serialization.SystemTextJson;
using Amazon.Lambda.SQSEvents;
using Amazon.SQS;
using BrightHome.Orders;

[assembly: LambdaSerializer(typeof(DefaultLambdaJsonSerializer))]

namespace BrightHome.OrderFunctions;

/// <summary>
/// Lambda handlers for the Chapter 5 design:
///   ReceiveOrder  POST /orders, saves the order, then sends a reserve-stock message
///   GetOrder      GET /orders/{orderId}
///   ReserveStock  reads the reserve-stock queue and asks the warehouse to reserve stock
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

    public Functions()
    {
        var store = new DynamoOrderStore(Dynamo.Value, Env("ORDERS_TABLE"));
        var warehouse = new DynamoWarehouseSimulator(Dynamo.Value, Env("PARTNER_SIM_TABLE"), TimeProvider.System);
        _service = new OrderService(store, new SqsWorkQueue(Sqs.Value, Env("RESERVE_STOCK_QUEUE_URL")), TimeProvider.System);

        // Optional teaching fault (see README): crash once per order after the warehouse
        // has reserved stock and before the order is updated.
        Func<string, Task>? fault = Environment.GetEnvironmentVariable("FAULT_INJECTION") == "crash-after-reserve-once"
            ? async orderId =>
            {
                if (await warehouse.TryClaimFaultAsync(orderId, CancellationToken.None))
                    throw new InvalidOperationException($"simulated crash after reserving stock for {orderId}");
            }
            : null;
        _worker = new ReserveStockWorker(store, warehouse, TimeProvider.System) { AfterWarehouseAnswered = fault };
    }

    /// <summary>For tests: supply your own store, queue and warehouse.</summary>
    public Functions(IOrderStore store, IWorkQueue queue, IWarehouse warehouse, Func<string, Task>? fault = null)
    {
        _service = new OrderService(store, queue, TimeProvider.System);
        _worker = new ReserveStockWorker(store, warehouse, TimeProvider.System) { AfterWarehouseAnswered = fault };
    }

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
