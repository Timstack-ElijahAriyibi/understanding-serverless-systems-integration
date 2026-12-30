using System.Text;
using System.Text.Json;
using Amazon.Lambda.APIGatewayEvents;
using Amazon.Lambda.Core;
using Amazon.Lambda.Serialization.SystemTextJson;
using BrightHome.Orders;

namespace BrightHome.OrderFunctions;

/// <summary>
/// The OrderProcess state machine's tasks (workflow/order-process.asl.json), and the
/// warehouse's dispatch-notice callback. Each handler is a thin wrapper around
/// OrderWorkflowTasks. The workflow handlers use camelCase JSON, because the state machine
/// reads fields such as $.reservation.Payload.outcome. An exception thrown here reaches
/// Step Functions under its type name, which is what the Retry and Catch rules match.
/// </summary>
public partial class Functions
{
    [LambdaSerializer(typeof(CamelCaseLambdaJsonSerializer))]
    public Task<ReserveTaskResult> WarehouseReserve(OrderTaskInput input, ILambdaContext context) =>
        Logged("warehouse-reserve", input.OrderId, context, () => _tasks.Value.ReserveStockAsync(input));

    [LambdaSerializer(typeof(CamelCaseLambdaJsonSerializer))]
    public Task<RecordTaskResult> RecordOrderState(RecordTaskInput input, ILambdaContext context) =>
        Logged("record-" + input.Status, input.OrderId, context, () => _tasks.Value.RecordAsync(input));

    [LambdaSerializer(typeof(CamelCaseLambdaJsonSerializer))]
    public Task<PaymentTaskResult> CapturePayment(OrderTaskInput input, ILambdaContext context) =>
        Logged("capture-payment", input.OrderId, context, () => _tasks.Value.CapturePaymentAsync(input));

    [LambdaSerializer(typeof(CamelCaseLambdaJsonSerializer))]
    public Task<PaymentTaskResult> ResolvePayment(OrderTaskInput input, ILambdaContext context) =>
        Logged("resolve-payment", input.OrderId, context, () => _tasks.Value.ResolvePaymentAsync(input));

    [LambdaSerializer(typeof(CamelCaseLambdaJsonSerializer))]
    public Task<ShipmentTaskResult> RequestShipment(OrderTaskInput input, ILambdaContext context) =>
        Logged("request-shipment", input.OrderId, context, () => _tasks.Value.RequestShipmentAsync(input));

    [LambdaSerializer(typeof(CamelCaseLambdaJsonSerializer))]
    public Task<string> RegisterDispatchWait(WaitTaskInput input, ILambdaContext context) =>
        Logged("register-dispatch-wait", input.OrderId, context, () => _tasks.Value.RegisterDispatchWaitAsync(input));

    [LambdaSerializer(typeof(CamelCaseLambdaJsonSerializer))]
    public Task<CompensationResult> VoidAuthorization(OrderTaskInput input, ILambdaContext context) =>
        Logged("void-authorization", input.OrderId, context, () => _tasks.Value.VoidAuthorizationAsync(input));

    [LambdaSerializer(typeof(CamelCaseLambdaJsonSerializer))]
    public Task<CompensationResult> ReleaseStock(OrderTaskInput input, ILambdaContext context) =>
        Logged("release-stock", input.OrderId, context, () => _tasks.Value.ReleaseStockAsync(input));

    [LambdaSerializer(typeof(CamelCaseLambdaJsonSerializer))]
    public Task<CompensationResult> RefundPayment(OrderTaskInput input, ILambdaContext context) =>
        Logged("refund-payment", input.OrderId, context, () => _tasks.Value.RefundPaymentAsync(input));

    /// <summary>
    /// POST /partners/warehouse/dispatch-notices. TEACHING STAND-IN: in this stage the route
    /// is protected only by AWS IAM, like the rest of the API; Chapter 11's stage checks a
    /// partner signature. The notice is recorded before anything else is decided.
    /// </summary>
    public async Task<APIGatewayHttpApiV2ProxyResponse> DispatchNotice(APIGatewayHttpApiV2ProxyRequest request, ILambdaContext context)
    {
        var body = request.IsBase64Encoded && request.Body is not null ? Encoding.UTF8.GetString(Convert.FromBase64String(request.Body)) : request.Body;
        NoticeBody? notice;
        try { notice = body is null ? null : JsonSerializer.Deserialize<NoticeBody>(body, NoticeJson); }
        catch (JsonException) { notice = null; }
        if (notice is not { ShipmentKey.Length: > 0, OrderId.Length: > 0, ShipmentId.Length: > 0, TrackingNumber.Length: > 0 })
            return new APIGatewayHttpApiV2ProxyResponse { StatusCode = 400, Body = """{"error":"shipmentKey, orderId, shipmentId and trackingNumber are required"}""" };
        try
        {
            var outcome = await _tasks.Value.HandleDispatchNoticeAsync(
                new Orders.DispatchNotice(notice.ShipmentKey, notice.OrderId, notice.ShipmentId, notice.TrackingNumber, DateTimeOffset.UtcNow));
            context.Logger.LogInformation($"operation=dispatch-notice shipmentKey={notice.ShipmentKey} outcome={outcome}");
            // Every outcome is a success for the warehouse: the notice is recorded.
            return new APIGatewayHttpApiV2ProxyResponse { StatusCode = 200, Body = $$"""{"outcome":"{{outcome}}"}""" };
        }
        catch (PermanentWorkException ex)
        {
            // Unknown order, or a shipment attempt the warehouse never accepted for this order:
            // nothing is recorded, and repeating the notice will not help.
            return new APIGatewayHttpApiV2ProxyResponse { StatusCode = 404, Body = $$"""{"error":"{{ex.Message}}"}""" };
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // Uncertain: the notice may be recorded but not yet applied. The warehouse retries,
            // and a repeat of a recorded-but-unapplied notice applies it (Chapter 9).
            context.Logger.LogWarning($"operation=dispatch-notice shipmentKey={notice.ShipmentKey} error={ex.GetType().Name} reason={ex.Message}");
            return new APIGatewayHttpApiV2ProxyResponse { StatusCode = 503, Body = """{"error":"not applied yet; please send the notice again"}""" };
        }
    }

    private sealed record NoticeBody(string ShipmentKey, string OrderId, string ShipmentId, string TrackingNumber);
    private static readonly JsonSerializerOptions NoticeJson = new(JsonSerializerDefaults.Web);

    private static async Task<T> Logged<T>(string operation, string orderId, ILambdaContext context, Func<Task<T>> work)
    {
        try
        {
            var result = await work();
            context.Logger.LogInformation($"operation={operation} orderId={orderId} result={JsonSerializer.Serialize(result)}");
            return result;
        }
        catch (Exception ex)
        {
            context.Logger.LogWarning($"operation={operation} orderId={orderId} error={ex.GetType().Name} reason={ex.Message}");
            throw; // Step Functions sees the error under the exception's type name
        }
    }
}
