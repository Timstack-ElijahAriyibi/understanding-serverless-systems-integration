namespace BrightHome.Orders;

/// <summary>
/// The warehouse's dispatch notice: "the parcel for BH1042-SHIP-1 has left as SH800".
/// It is recorded as DISPATCHNOTICE#BH1042-SHIP-1 before anything else is decided
/// (Chapter 9, "Callbacks that arrive at awkward times"). Recorded is not the same as
/// applied: AppliedAt is set only once the workflow is known to have received it.
/// </summary>
public sealed record DispatchNotice(string ShipmentKey, string OrderId, string ShipmentId, string TrackingNumber, DateTimeOffset ReceivedAt,
    DateTimeOffset? AppliedAt = null);

/// <summary>
/// BrightHome's own evidence that the warehouse accepted a shipment request, recorded as
/// SHIPMENT#BH1042-SHIP-1 by the RequestShipment task. A dispatch notice is accepted only for
/// a shipment attempt recorded here, for the same order.
/// </summary>
public sealed record AcceptedShipment(string ShipmentKey, string OrderId, string ReservationId, DateTimeOffset AcceptedAt);

/// <summary>
/// A business operation with its own identity, such as the refund BH1042-REFUND-1, and
/// the evidence for its state: Requested, Confirmed, Declined or Unknown (Chapter 7,
/// "Financial operations"). Recorded before the provider is called, so a crash leaves
/// evidence that the request may have been sent.
/// </summary>
public sealed record OperationRecord(string OperationKey, string Kind, string OrderId, string State, string? ProviderReference, DateTimeOffset UpdatedAt);

/// <summary>What the workflow tasks keep beside the order, in the same Orders table.</summary>
public interface IWorkflowRecords
{
    /// <summary>Records a dispatch notice only if none exists for its shipment key. False if it was already there.</summary>
    Task<bool> TryRecordDispatchNoticeAsync(DispatchNotice notice, CancellationToken ct);

    Task<DispatchNotice?> GetDispatchNoticeAsync(string shipmentKey, CancellationToken ct);

    /// <summary>Marks a recorded notice as applied to the workflow (sets AppliedAt once).</summary>
    Task MarkDispatchNoticeAppliedAsync(string shipmentKey, DateTimeOffset appliedAt, CancellationToken ct);

    /// <summary>Records that the warehouse accepted this shipment attempt. Recording it again changes nothing.</summary>
    Task SaveAcceptedShipmentAsync(AcceptedShipment shipment, CancellationToken ct);

    Task<AcceptedShipment?> GetAcceptedShipmentAsync(string shipmentKey, CancellationToken ct);

    /// <summary>Stores the task token the workflow is waiting on, under the shipment key (TASKTOKEN#BH1042-SHIP-1).</summary>
    Task SaveTaskTokenAsync(string shipmentKey, string taskToken, CancellationToken ct);

    Task<string?> GetTaskTokenAsync(string shipmentKey, CancellationToken ct);

    /// <summary>
    /// Creates or updates an operation record (OPERATION#BH1042-REFUND-1). A final state,
    /// Confirmed or Declined, is never overwritten: returns false, changing nothing, if the
    /// operation is already final, so a late Requested or Unknown cannot undo it.
    /// </summary>
    Task<bool> SaveOperationAsync(OperationRecord operation, CancellationToken ct);

    Task<OperationRecord?> GetOperationAsync(string operationKey, CancellationToken ct);
}

public enum CallbackResult
{
    /// <summary>Step Functions accepted the result; the workflow moves on.</summary>
    Delivered,
    /// <summary>
    /// The task has already closed, for example because it timed out (TaskTimedOut), or
    /// the token is no longer valid (InvalidToken, TaskDoesNotExist).
    /// </summary>
    TaskClosed,
}

/// <summary>SendTaskSuccess, behind an interface so the logic can be tested without AWS.</summary>
public interface ITaskCallbacks
{
    Task<CallbackResult> SendSuccessAsync(string taskToken, string outputJson, CancellationToken ct);
}

public enum StartResult
{
    /// <summary>A new execution was started.</summary>
    Started,
    /// <summary>An execution with this name and input is running; Step Functions returned it instead of starting another.</summary>
    AlreadyRunning,
    /// <summary>ExecutionAlreadyExists: the name belongs to a closed execution, or to one with different input.</summary>
    NameInUse,
}

/// <summary>StartExecution and DescribeExecution, behind an interface.</summary>
public interface IWorkflowStarter
{
    Task<StartResult> StartAsync(string executionName, string inputJson, CancellationToken ct);

    /// <summary>RUNNING, SUCCEEDED, FAILED, TIMED_OUT, ABORTED or PENDING_REDRIVE; null if no such execution.</summary>
    Task<string?> GetStatusAsync(string executionName, CancellationToken ct);
}

// ---------------------------------------------------------------- errors the workflow reacts to
// Lambda reports an unhandled exception to Step Functions under the exception's type name,
// so these names appear in the state machine's Retry and Catch rules
// (workflow/order-process.asl.json).

/// <summary>A capture or refund whose outcome is still unknown after a lookup. The workflow asks again later.</summary>
public sealed class PaymentStillUnknownException(string message) : Exception(message);

/// <summary>
/// A Record step asked for a move that the order's current state does not allow, such as
/// StockReserved for an order that is already Shipped. The workflow puts the order on hold.
/// </summary>
public sealed class OrderStateConflictException(string message) : Exception(message);
