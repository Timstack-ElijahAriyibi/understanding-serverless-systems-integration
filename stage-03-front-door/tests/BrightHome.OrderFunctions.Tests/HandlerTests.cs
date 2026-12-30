using Amazon.Lambda.APIGatewayEvents;
using Amazon.Lambda.TestUtilities;
using BrightHome.OrderFunctions;

namespace BrightHome.OrderFunctions.Tests;

/// <summary>Runs the real ReceiveOrder handler with API Gateway (HTTP API, payload 2.0) events.</summary>
public class HandlerTests
{
    private const string Order = """
    { "submissionKey": "S900", "customerId": "C2207",
      "items": [ { "productCode": "LAMP01", "quantity": 1 } ],
      "deliveryAddress": { "line1": "14 Orchard Row", "city": "Columbus", "state": "OH", "zipCode": "43215-1204", "country": "US" },
      "paymentAuthorization": "PA311", "currency": "USD" }
    """;

    private static APIGatewayHttpApiV2ProxyRequest Post(string body, string? customer = "C2207", bool base64 = false) => new()
    {
        Body = base64 ? Convert.ToBase64String(System.Text.Encoding.UTF8.GetBytes(body)) : body,
        IsBase64Encoded = base64,
        Headers = customer is null ? null : new Dictionary<string, string> { ["x-demo-customer-id"] = customer },
    };

    [Fact]
    public void Valid_order_returns_validation_passed_and_trusted_total()
    {
        var response = new Functions().ReceiveOrder(Post(Order), new TestLambdaContext());
        Assert.Equal(200, response.StatusCode);
        Assert.Equal("""{"result":"Validation passed","total":"31.22"}""", response.Body);
        Assert.Equal("application/json", response.Headers["content-type"]);
    }

    [Fact]
    public void Base64_body_is_decoded() =>
        Assert.Equal(200, new Functions().ReceiveOrder(Post(Order, base64: true), new TestLambdaContext()).StatusCode);

    [Fact]
    public void Invalid_base64_is_treated_as_unreadable() =>
        Assert.Equal(400, new Functions().ReceiveOrder(new APIGatewayHttpApiV2ProxyRequest { Body = "%%%", IsBase64Encoded = true,
            Headers = new Dictionary<string, string> { ["x-demo-customer-id"] = "C2207" } }, new TestLambdaContext()).StatusCode);

    [Fact]
    public void No_headers_at_all_is_401_not_a_crash() =>
        Assert.Equal(401, new Functions().ReceiveOrder(Post(Order, customer: null), new TestLambdaContext()).StatusCode);
}
