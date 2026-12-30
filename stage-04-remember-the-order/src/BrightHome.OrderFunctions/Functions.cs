using System.Text;
using Amazon.DynamoDBv2;
using Amazon.Lambda.APIGatewayEvents;
using Amazon.Lambda.Core;
using Amazon.Lambda.Serialization.SystemTextJson;
using BrightHome.Orders;

[assembly: LambdaSerializer(typeof(DefaultLambdaJsonSerializer))]

namespace BrightHome.OrderFunctions;

/// <summary>
/// Lambda handlers for the Chapter 4 design. API Gateway (HTTP API, payload
/// format 2.0) invokes them; they hand the request to OrderService and turn its
/// reply back into the shape API Gateway expects (Chapter 3, "What the function
/// actually receives").
/// </summary>
public class Functions
{
    /// <summary>
    /// TEACHING STAND-IN, NOT AUTHENTICATION. In stages 3 and 4 the caller says
    /// which customer they are in this header. The API itself is protected by AWS
    /// IAM, so only someone with your AWS credentials can call it at all, but a
    /// real shop must identify customers by sign-in. The Chapter 11 stage replaces this.
    /// </summary>
    public const string DemoCustomerHeader = "x-demo-customer-id";

    // Created once per execution environment and reused while that environment
    // stays warm. Nothing about orders is kept here: orders live in DynamoDB.
    // Lazy, so that tests which supply their own store never create a client.
    private static readonly Lazy<IAmazonDynamoDB> Dynamo = new(() => new AmazonDynamoDBClient());

    private readonly OrderService _service;

    public Functions()
        : this(new DynamoOrderStore(Dynamo.Value,
            Environment.GetEnvironmentVariable("ORDERS_TABLE")
            ?? throw new InvalidOperationException("ORDERS_TABLE is not set")))
    {
    }

    public Functions(IOrderStore store) => _service = new OrderService(store, TimeProvider.System);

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
        Log(context, "receive-order", reply);
        return ToResponse(reply);
    }

    /// <summary>Handler for GET /orders/{orderId}.</summary>
    public async Task<APIGatewayHttpApiV2ProxyResponse> GetOrder(APIGatewayHttpApiV2ProxyRequest request, ILambdaContext context)
    {
        var orderId = Lookup(request.PathParameters, "orderId");
        var reply = await _service.GetStatusAsync(orderId, Caller(request));
        Log(context, "get-order", reply);
        return ToResponse(reply);
    }

    // HTTP APIs pass header names in lower case.
    private static string? Caller(APIGatewayHttpApiV2ProxyRequest request) =>
        Lookup(request.Headers, DemoCustomerHeader);

    private static string? Lookup(IDictionary<string, string>? values, string name) =>
        values is not null && values.TryGetValue(name, out var value) ? value : null;

    private static APIGatewayHttpApiV2ProxyResponse ToResponse(ApiReply reply) => new()
    {
        StatusCode = reply.StatusCode,
        Body = reply.Body,
        Headers = reply.Headers?.ToDictionary() ?? [],
    };

    // Logs say what happened and to which order, without addresses or payment
    // references (Chapter 11, "Leave a trail that answers a question"). The reply
    // bodies contain only order references, statuses and error messages.
    private static void Log(ILambdaContext context, string operation, ApiReply reply) =>
        context.Logger.LogInformation($"operation={operation} status={reply.StatusCode} reply={reply.Body}");
}
