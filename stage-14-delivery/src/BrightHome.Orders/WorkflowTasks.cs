using System.Text.Json;

namespace BrightHome.Orders;

// ---------------------------------------------------------------- task inputs and results
// These are the payloads the state machine sends to each Lambda task, and the answers it
// reads back. Property names are camelCase in JSON, as in workflow/order-process.asl.json.

/// <summary>The input most tasks receive: the order and which attempt this is (1, or 2 after a re-reservation).</summary>
public sealed record OrderTaskInput(string OrderId, int Attempt = 1);

public sealed record ReserveTaskResult(string Outcome, string? ReservationId, DateTimeOffset? ExpiresAt);

/// <summary>A Record step: move the order to <see cref="Status"/> with this evidence.</summary>
public sealed record RecordTaskInput(
    string OrderId,
    string Status,
    string? ReservationId = null,
    DateTimeOffset? ExpiresAt = null,
    string? CaptureId = null,
    string? ShipmentId = null,
    string? TrackingNumber = null,
    string? HoldReason = null);

public sealed record RecordTaskResult(string Outcome, int Revision);

/// <summary>Confirmed, Declined, Unknown, or ReservationTooClose (fewer than five minutes left on the reservation).</summary>
public sealed record PaymentTaskResult(string Outcome, string? CaptureId);

public sealed record ShipmentTaskResult(string Outcome);

public sealed record WaitTaskInput(string OrderId, int Attempt, string TaskToken);

public sealed record CompensationResult(string Outcome);

/// <summary>What happened when a dispatch notice arrived.</summary>
public enum NoticeOutcome
{
    /// <summary>Recorded, and the waiting workflow was resumed.</summary>
    Resumed,
    /// <summary>Recorded; no workflow is waiting yet. It will find the notice when it starts waiting.</summary>
    RecordedEarly,
    /// <summary>
    /// The same notice had already been recorded and applied (the order has moved past
    /// ShipmentRequested). Nothing more was done.
    /// </summary>
    Duplicate,
    /// <summary>
    /// The notice had been recorded but never applied; this repeat resumed the waiting workflow.
    /// </summary>
    ResumedOnRepeat,
    /// <summary>Recorded, but the workflow's task had already closed (for example after its 48-hour timeout).</summary>
    RecordedTaskClosed,
    /// <summary>A notice for a shipment key already recorded with a different shipment. Not applied; a person is alerted.</summary>
    Conflict,
}

/// <summary>
/// The work behind each task of the OrderProcess state machine (Chapter 9). Every method
/// is written to be safe if Step Functions runs it again, whether through a Retry rule, a
/// redrive or a recovery execution:
///  - it reads the order first and does nothing that the order's state shows is done;
///  - every request to a partner carries the same operation key for the same intention;
///  - every change to the order is conditional on its revision (TryTransitionAsync).
/// </summary>
public sealed class OrderWorkflowTasks(
    IOrderStore orders,
    IWorkflowRecords records,
    IWarehouse warehouse,
    IPaymentProvider payments,
    ITaskCallbacks callbacks,
    IAlerts alerts,
    TimeProvider clock)
{
    public const int HoldMinutes = 30;

    /// <summary>BrightHome's rule: do not capture money against a reservation with less than this left (Chapter 9).</summary>
    public static readonly TimeSpan CaptureMargin = TimeSpan.FromMinutes(5);

    public static string ReserveKey(string orderId, int attempt) => $"{orderId}-RESERVE-{attempt}";
    public static string PaymentKey(string orderId) => $"{orderId}-PAYMENT-1";
    public static string ShipKey(string orderId, int attempt) => $"{orderId}-SHIP-{attempt}";
    public static string VoidKey(string orderId) => $"{orderId}-VOID-1";
    public static string ReleaseKey(string orderId) => $"{orderId}-RELEASE-1";
    public static string RefundKey(string orderId) => $"{orderId}-REFUND-1";

    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    // ---------------------------------------------------------------- ReserveStock / ReReserveStock

    public async Task<ReserveTaskResult> ReserveStockAsync(OrderTaskInput input, CancellationToken ct = default)
    {
        var order = await Order(input.OrderId, ct);

        // Already recorded? Return what was recorded instead of asking again.
        if (input.Attempt == 1 && order.Status != "Received" && order.Reservation is not null)
            return new ReserveTaskResult("Reserved", order.Reservation.ReservationId, order.Reservation.ExpiresAt);

        var lines = new List<WarehouseLine>();
        foreach (var item in order.Items)
        {
            var sku = ProductCodes.WarehouseSku(item.ProductCode)
                ?? throw new PermanentWorkException($"no warehouse code for product {item.ProductCode}");
            lines.Add(new WarehouseLine(sku, item.Quantity));
        }

        // The same intention always carries the same key, so a repeat returns the same reservation.
        var result = await warehouse.ReserveAsync(new ReservationRequest(ReserveKey(order.OrderId, input.Attempt), lines, HoldMinutes), ct);
        return result.Outcome == ReservationOutcome.Reserved
            ? new ReserveTaskResult("Reserved", result.ReservationId, result.ExpiresAt)
            : new ReserveTaskResult("Unavailable", null, null);
    }

    // ---------------------------------------------------------------- Record steps

    /// <summary>
    /// Moves the order to a new status, with its evidence and its news, in one transaction.
    /// Safe to repeat: if the order already shows this status and evidence, nothing changes.
    /// </summary>
    public async Task<RecordTaskResult> RecordAsync(RecordTaskInput input, CancellationToken ct = default)
    {
        for (int attempt = 0; attempt < 3; attempt++)
        {
            var order = await Order(input.OrderId, ct);
            if (AlreadyRecorded(order, input)) return new RecordTaskResult("AlreadyRecorded", order.Revision);
            if (!OrderStates.CanMove(order.Status, input.Status))
                throw new OrderStateConflictException($"order {order.OrderId} is {order.Status}; it cannot move to {input.Status}");

            var now = clock.GetUtcNow();
            var reservation = input.ReservationId is not null && input.ExpiresAt is not null
                ? new ReservationRecord(input.ReservationId, input.ExpiresAt.Value) : null;
            var changes = new OrderChanges(reservation, input.CaptureId, input.ShipmentId, input.TrackingNumber, input.HoldReason);
            var changed = order with
            {
                Status = input.Status,
                Revision = order.Revision + 1,
                UpdatedAt = now,
                Reservation = reservation ?? order.Reservation,
                PaymentCaptureId = input.CaptureId ?? order.PaymentCaptureId,
                ShipmentId = input.ShipmentId ?? order.ShipmentId,
                TrackingNumber = input.TrackingNumber ?? order.TrackingNumber,
                HoldReason = input.HoldReason ?? order.HoldReason,
            };
            var news = new List<OutboxRecord>();
            foreach (var eventType in OrderStates.EventsFor(order.Status, input.Status))
                news.Add(OrderEvents.For("E" + (OrderService.FirstEventNumber - 1 + await orders.NextEventNumberAsync(ct)), eventType, changed, now));

            if (await orders.TryTransitionAsync(order.OrderId, order.Revision, input.Status, changes, news, now, ct))
                return new RecordTaskResult("Recorded", changed.Revision);
            // Someone changed the order since we read it. Read again and decide again.
        }
        throw new InvalidOperationException($"order {input.OrderId} kept changing; try again");
    }

    private static bool AlreadyRecorded(OrderRecord order, RecordTaskInput input) =>
        order.Status == input.Status && input.Status switch
        {
            // PaymentConfirmed can be recorded twice on purpose: the second time with a new
            // reservation after the first expired. Only the same reservation counts as a repeat.
            "PaymentConfirmed" => input.ReservationId is null || order.Reservation?.ReservationId == input.ReservationId,
            _ => true,
        };

    // ---------------------------------------------------------------- CapturePayment / ResolvePayment

    public async Task<PaymentTaskResult> CapturePaymentAsync(OrderTaskInput input, CancellationToken ct = default)
    {
        var order = await Order(input.OrderId, ct);
        if (order.PaymentCaptureId is not null) return new PaymentTaskResult("Confirmed", order.PaymentCaptureId);

        // Do not take money for a lamp that is about to be released.
        if (order.Reservation is null || order.Reservation.ExpiresAt - clock.GetUtcNow() < CaptureMargin)
            return new PaymentTaskResult("ReservationTooClose", null);

        var request = new CaptureRequest(PaymentKey(order.OrderId), order.PaymentAuthorization,
            Money.ToMinorUnits(order.Total, order.Currency), order.Currency);
        try
        {
            return ToTaskResult(await payments.CaptureAsync(request, ct));
        }
        catch (PaymentTimeoutException)
        {
            // No answer: the capture may or may not have happened (Chapter 2). Ask, using the same key.
            var found = await payments.LookupAsync(request.IdempotencyKey, ct);
            if (found.Outcome != PaymentOutcome.NotFound) return ToTaskResult(found);

            // The provider never received it, so asking again with the SAME key is safe.
            try { return ToTaskResult(await payments.CaptureAsync(request, ct)); }
            catch (PaymentTimeoutException) { return new PaymentTaskResult("Unknown", null); }
        }
    }

    /// <summary>
    /// Used after PaymentOutcomeUnknown: looks the capture up by its key. If the answer is
    /// still unknown it throws PaymentStillUnknownException, and the workflow's Retry rule
    /// asks again later; after the last attempt, the order is held for payment review.
    /// </summary>
    public async Task<PaymentTaskResult> ResolvePaymentAsync(OrderTaskInput input, CancellationToken ct = default)
    {
        var order = await Order(input.OrderId, ct);
        if (order.PaymentCaptureId is not null) return new PaymentTaskResult("Confirmed", order.PaymentCaptureId);
        var found = await payments.LookupAsync(PaymentKey(order.OrderId), ct);
        return found.Outcome switch
        {
            PaymentOutcome.Captured or PaymentOutcome.Declined => ToTaskResult(found),
            _ => throw new PaymentStillUnknownException($"capture {PaymentKey(order.OrderId)} is still {found.Outcome}"),
        };
    }

    private static PaymentTaskResult ToTaskResult(PaymentResult r) => r.Outcome switch
    {
        PaymentOutcome.Captured => new PaymentTaskResult("Confirmed", r.CaptureId),
        PaymentOutcome.Declined => new PaymentTaskResult("Declined", null),
        _ => new PaymentTaskResult("Unknown", null),
    };

    // ---------------------------------------------------------------- RequestShipment and WaitForDispatch

    public async Task<ShipmentTaskResult> RequestShipmentAsync(OrderTaskInput input, CancellationToken ct = default)
    {
        var order = await Order(input.OrderId, ct);
        if (order.Status is "ShipmentRequested" or "Shipped" or "Delivered") return new ShipmentTaskResult("Accepted");
        if (order.Reservation is null) throw new OrderStateConflictException($"order {order.OrderId} has no reservation");

        var key = ShipKey(order.OrderId, input.Attempt);
        var acceptance = await warehouse.RequestShipmentAsync(new ShipmentRequest(key, order.Reservation.ReservationId, order.OrderId), ct);
        if (acceptance.Outcome == ShipmentOutcome.Accepted)
            await records.SaveAcceptedShipmentAsync(new AcceptedShipment(key, order.OrderId, order.Reservation.ReservationId, clock.GetUtcNow()), ct);
        return new ShipmentTaskResult(acceptance.Outcome == ShipmentOutcome.Accepted ? "Accepted" : "ReservationExpired");
    }

    /// <summary>
    /// The WaitForDispatch task (".waitForTaskToken"). Stores the token, then looks for a
    /// notice that may already have arrived; if there is one, completes the task at once.
    /// </summary>
    public async Task<string> RegisterDispatchWaitAsync(WaitTaskInput input, CancellationToken ct = default)
    {
        var key = ShipKey(input.OrderId, input.Attempt);
        await records.SaveTaskTokenAsync(key, input.TaskToken, ct);
        var early = await records.GetDispatchNoticeAsync(key, ct);
        if (early is null) return "Waiting";
        if (await callbacks.SendSuccessAsync(input.TaskToken, NoticeOutput(early), ct) == CallbackResult.Delivered)
            await records.MarkDispatchNoticeAppliedAsync(key, clock.GetUtcNow(), ct);
        return "CompletedFromEarlyNotice";
    }

    /// <summary>
    /// A dispatch notice from the warehouse (Chapter 9's table of awkward callbacks).
    ///  1. Correlate: the notice must name an order that exists, and a shipment attempt that
    ///     the warehouse accepted for that order (SHIPMENT#BH1042-SHIP-1, recorded by the
    ///     RequestShipment task). A key with the right prefix but no accepted attempt is refused.
    ///     Untested edge case: a notice that arrives in the moment between the warehouse
    ///     accepting and BrightHome saving that acceptance is refused too. A real deployment
    ///     would need the warehouse to retry such a notice later.
    ///  2. Record it, durably and only once.
    ///  3. Apply it: SendTaskSuccess with the stored token. Only then is it marked applied.
    ///  4. Confirm: the order's own state (Shipped or Delivered) is the evidence that the
    ///     shipment was processed. A closed task proves nothing on its own: the wait may have
    ///     timed out instead.
    /// Recording and applying are separate operations in separate services, and no
    /// transaction covers both, so a repeat of a recorded-but-unapplied notice applies it.
    /// </summary>
    public async Task<NoticeOutcome> HandleDispatchNoticeAsync(DispatchNotice notice, CancellationToken ct = default)
    {
        var order = await orders.GetOrderAsync(notice.OrderId, ct)
            ?? throw new PermanentWorkException($"dispatch notice for unknown order {notice.OrderId}");
        var accepted = await records.GetAcceptedShipmentAsync(notice.ShipmentKey, ct);
        if (accepted is null || accepted.OrderId != notice.OrderId)
            throw new PermanentWorkException($"no shipment {notice.ShipmentKey} was accepted for order {notice.OrderId}");

        var isNew = await records.TryRecordDispatchNoticeAsync(notice, ct);
        if (!isNew)
        {
            var recorded = await records.GetDispatchNoticeAsync(notice.ShipmentKey, ct) ?? notice;
            if (recorded.ShipmentId != notice.ShipmentId || recorded.OrderId != notice.OrderId)
            {
                alerts.Raise("DispatchNoticeConflict", notice.OrderId,
                    $"{notice.ShipmentKey} was recorded as {recorded.ShipmentId}; a later notice says {notice.ShipmentId}");
                return NoticeOutcome.Conflict;
            }
            if (recorded.AppliedAt is not null || order.Status is "Shipped" or "Delivered")
            {
                if (recorded.AppliedAt is null) await records.MarkDispatchNoticeAppliedAsync(notice.ShipmentKey, clock.GetUtcNow(), ct);
                return NoticeOutcome.Duplicate;
            }
            if (order.Status != "ShipmentRequested") return NoticeOutcome.Duplicate; // on hold: the recorded notice is the evidence
            // Recorded before but never applied, for example because the adapter stopped
            // between recording it and resuming the workflow. Apply it now, as first recorded.
            notice = recorded;
        }

        var token = await records.GetTaskTokenAsync(notice.ShipmentKey, ct);
        if (token is null) return NoticeOutcome.RecordedEarly;

        // If this call fails or its reply is lost, the exception reaches the warehouse as an
        // error, the notice stays recorded but unapplied, and the warehouse's retry applies it.
        var delivered = await callbacks.SendSuccessAsync(token, NoticeOutput(notice), ct);
        if (delivered == CallbackResult.Delivered)
        {
            await records.MarkDispatchNoticeAppliedAsync(notice.ShipmentKey, clock.GetUtcNow(), ct);
            return isNew ? NoticeOutcome.Resumed : NoticeOutcome.ResumedOnRepeat;
        }

        // The task has closed (TaskTimedOut, InvalidToken or TaskDoesNotExist). That alone does
        // not prove an earlier call succeeded: the wait may have timed out. The order decides.
        var current = await orders.GetOrderAsync(notice.OrderId, ct);
        if (current?.Status is "Shipped" or "Delivered")
        {
            await records.MarkDispatchNoticeAppliedAsync(notice.ShipmentKey, clock.GetUtcNow(), ct);
            return NoticeOutcome.Duplicate;
        }
        alerts.Raise("DispatchNoticeAfterTaskClosed", notice.OrderId, $"{notice.ShipmentKey} shipped as {notice.ShipmentId}");
        return NoticeOutcome.RecordedTaskClosed;
    }

    private static string NoticeOutput(DispatchNotice n) =>
        JsonSerializer.Serialize(new { shipmentId = n.ShipmentId, trackingNumber = n.TrackingNumber }, Json);

    // ---------------------------------------------------------------- compensations

    /// <summary>Stock unavailable: release the hold on Mara's card (BH1042-VOID-1).</summary>
    public async Task<CompensationResult> VoidAuthorizationAsync(OrderTaskInput input, CancellationToken ct = default)
    {
        var order = await Order(input.OrderId, ct);
        await payments.VoidAuthorizationAsync(VoidKey(order.OrderId), order.PaymentAuthorization, ct);
        return new CompensationResult("Voided");
    }

    /// <summary>Payment declined: return the lamp to sale (BH1042-RELEASE-1).</summary>
    public async Task<CompensationResult> ReleaseStockAsync(OrderTaskInput input, CancellationToken ct = default)
    {
        var order = await Order(input.OrderId, ct);
        if (order.Reservation is null) return new CompensationResult("NothingToRelease");
        await warehouse.ReleaseAsync(ReleaseKey(order.OrderId), order.Reservation.ReservationId, ct);
        return new CompensationResult("Released");
    }

    /// <summary>
    /// Paid, but no stock to ship: refund (BH1042-REFUND-1). The refund is a financial
    /// operation of its own. It is recorded as Requested before the provider is asked,
    /// and marked Confirmed only on the provider's answer; a timeout leaves it Unknown
    /// and the workflow holds the order for payment review.
    /// </summary>
    public async Task<CompensationResult> RefundPaymentAsync(OrderTaskInput input, CancellationToken ct = default)
    {
        var order = await Order(input.OrderId, ct);
        var key = RefundKey(order.OrderId);
        var existing = await records.GetOperationAsync(key, ct);
        if (existing?.State == "Confirmed") return new CompensationResult("Refunded");
        if (order.PaymentCaptureId is null) throw new OrderStateConflictException($"order {order.OrderId} has no capture to refund");

        if (!await records.SaveOperationAsync(new OperationRecord(key, "Refund", order.OrderId, "Requested", null, clock.GetUtcNow()), ct))
            return new CompensationResult("Refunded"); // another copy of this task has already confirmed it
        try
        {
            await payments.RefundAsync(key, order.PaymentCaptureId, Money.ToMinorUnits(order.Total, order.Currency), ct);
        }
        catch (PaymentTimeoutException)
        {
            // Never lowers a Confirmed refund back to Unknown: the write is conditional.
            if (!await records.SaveOperationAsync(new OperationRecord(key, "Refund", order.OrderId, "Unknown", null, clock.GetUtcNow()), ct))
                return new CompensationResult("Refunded");
            throw new PaymentStillUnknownException($"refund {key} outcome unknown");
        }
        await records.SaveOperationAsync(new OperationRecord(key, "Refund", order.OrderId, "Confirmed", key, clock.GetUtcNow()), ct);
        return new CompensationResult("Refunded");
    }

    private async Task<OrderRecord> Order(string orderId, CancellationToken ct) =>
        await orders.GetOrderAsync(orderId, ct) ?? throw new PermanentWorkException($"order {orderId} does not exist");
}
