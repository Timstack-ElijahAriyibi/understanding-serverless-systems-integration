using System.Text;
using Amazon.Lambda.APIGatewayEvents;
using Amazon.Lambda.Core;
using Amazon.Lambda.Serialization.SystemTextJson;
using BrightHome.Orders;

[assembly: LambdaSerializer(typeof(DefaultLambdaJsonSerializer))]

namespace BrightHome.OrderFunctions;

/// <summary>
/// The ReceiveOrder function from Chapter 3. API Gateway (HTTP API, payload
/// format 2.0) invokes it with the request; it validates the order and replies.
/// </summary>
public class Functions
{
    /// <summary>
    /// TEACHING STAND-IN, NOT AUTHENTICATION. The caller says which customer they
    /// are in this header. The API itself is protected by AWS IAM, so only someone
    /// with your AWS credentials can call it. The Chapter 11 stage replaces this.
    /// </summary>
    public const string DemoCustomerHeader = "x-demo-customer-id";

    /// <summary>Handler for POST /orders.</summary>
    public APIGatewayHttpApiV2ProxyResponse ReceiveOrder(APIGatewayHttpApiV2ProxyRequest request, ILambdaContext context)
    {
        // The body arrives as text (Chapter 3, "What the function actually receives").
        string? body = request.Body;
        if (request.IsBase64Encoded && body is not null)
        {
            try { body = Encoding.UTF8.GetString(Convert.FromBase64String(body)); }
            catch (FormatException) { body = null; } // treated as an unreadable body: 400
        }

        string? caller = request.Headers is not null && request.Headers.TryGetValue(DemoCustomerHeader, out var c) ? c : null;
        var reply = ValidationService.Check(body, caller);

        // Log what happened without copying the address or payment reference.
        context.Logger.LogInformation($"operation=validate-order status={reply.StatusCode} reply={reply.Body}");

        return new APIGatewayHttpApiV2ProxyResponse
        {
            StatusCode = reply.StatusCode,
            Body = reply.Body,
            Headers = reply.Headers?.ToDictionary() ?? [],
        };
    }
}
