using System.Text.Json;

namespace BrightHome.Orders;

/// <summary>
/// The order coordinator (Chapter 9, "Starting exactly one workflow per order"). It reads
/// OrderReceived from the order-coordinator queue and starts the OrderProcess workflow,
/// named order-BH1042. Three protections work together:
///  1. it starts a workflow only for an order that is still Received (a read: no new dual write);
///  2. the execution name means two starts within the reservation period make one execution;
///  3. when the name is already in use, it asks what happened to that execution. A failed
///     one means the order was left behind: it raises an alert and starts nothing,
///     because recovery is a decision for a person, not something a repeated message
///     should trigger.
/// </summary>
public sealed class OrderCoordinator(IOrderStore orders, IWorkflowStarter workflows, IAlerts alerts) : IEventHandler
{
    public static string ExecutionName(string orderId) => "order-" + orderId;

    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    public async Task<WorkOutcome> ProcessAsync(string messageBody, CancellationToken ct = default)
    {
        var message = OrderEvents.Parse(messageBody);
        if (message.EventType != "OrderReceived") return WorkOutcome.AlreadyDone; // not for the coordinator

        // A replayed event is never a reason to start a business process (Chapter 13).
        if (message.ReplayName is not null) return WorkOutcome.AlreadyDone;

        var order = await orders.GetOrderAsync(message.OrderId, ct)
            ?? throw new PermanentWorkException($"order {message.OrderId} does not exist");
        if (order.Status != "Received") return WorkOutcome.AlreadyDone;

        var name = ExecutionName(order.OrderId);
        // Same name and the same input every time, so a repeat is recognized as a repeat.
        var input = JsonSerializer.Serialize(new { orderId = order.OrderId, eventId = message.EventId, attempt = 1 }, Json);
        var started = await workflows.StartAsync(name, input, ct);
        if (started != StartResult.NameInUse) return started == StartResult.Started ? WorkOutcome.Done : WorkOutcome.AlreadyDone;

        // "Already exists" is not the same as "in hand".
        var status = await workflows.GetStatusAsync(name, ct);
        if (status is "RUNNING" or "SUCCEEDED" or "PENDING_REDRIVE") return WorkOutcome.AlreadyDone;

        alerts.Raise("OrderStranded", order.OrderId, $"{name} is {status ?? "missing"} while the order is still Received");
        return WorkOutcome.NeedsRecovery;
    }
}
