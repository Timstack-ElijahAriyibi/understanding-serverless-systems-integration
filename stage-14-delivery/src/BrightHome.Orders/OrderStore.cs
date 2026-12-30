namespace BrightHome.Orders;

/// <summary>The order as it is saved: the ORDER#BH1042 item in Chapter 4.</summary>
public sealed record OrderRecord(
    string OrderId,
    string CustomerId,
    string SubmissionKey,
    IReadOnlyList<PricedLine> Items,
    decimal SalesTax,
    decimal DeliveryCharge,
    decimal Total,
    string Currency,
    DeliveryAddress DeliveryAddress,
    string PaymentAuthorization,
    string Status,
    DateTimeOffset CreatedAt,
    DateTimeOffset UpdatedAt,
    int Revision,
    ReservationRecord? Reservation = null,
    string? PaymentCaptureId = null,
    string? ShipmentId = null,
    string? TrackingNumber = null,
    string? HoldReason = null);

/// <summary>
/// Evidence recorded with a status change (Chapter 9's "Record" steps). Only the values
/// that are set are written; the rest of the order is left as it is.
/// </summary>
public sealed record OrderChanges(
    ReservationRecord? Reservation = null,
    string? PaymentCaptureId = null,
    string? ShipmentId = null,
    string? TrackingNumber = null,
    string? HoldReason = null);

/// <summary>The warehouse's evidence that stock is set aside: R501, expiring at 10:33 (Chapter 5).</summary>
public sealed record ReservationRecord(string ReservationId, DateTimeOffset ExpiresAt);

/// <summary>The SUBMISSION#S900 item: which order a submission key produced, and its fingerprint.</summary>
public sealed record SubmissionRecord(string SubmissionKey, string OrderId, string RequestFingerprint, DateTimeOffset CreatedAt);

public enum CreateResult
{
    /// <summary>Both items were written together.</summary>
    Created,
    /// <summary>Nothing was written, because this submission key had already been used.</summary>
    SubmissionAlreadyExists,
}

/// <summary>
/// What BrightHome needs from its order database. The DynamoDB version is in
/// BrightHome.OrderFunctions; the scenario runner uses a simple in-memory version.
/// </summary>
public interface IOrderStore
{
    /// <summary>Adds 1 to the order counter and returns the new value, atomically.</summary>
    Task<long> NextOrderNumberAsync(CancellationToken ct);

    /// <summary>Adds 1 to the event counter and returns the new value, atomically.</summary>
    Task<long> NextEventNumberAsync(CancellationToken ct);

    /// <summary>
    /// Writes the submission, the order and its outbox item together, in one
    /// transaction, and only if none already exists (Chapter 6). Must never write some
    /// without the others. Throws if the store cannot give a clear answer.
    /// </summary>
    Task<CreateResult> TryCreateAsync(SubmissionRecord submission, OrderRecord order, OutboxRecord outbox, CancellationToken ct);

    Task<SubmissionRecord?> GetSubmissionAsync(string submissionKey, CancellationToken ct);

    Task<OrderRecord?> GetOrderAsync(string orderId, CancellationToken ct);

    /// <summary>
    /// Moves an order to a new status, writes the evidence in <paramref name="changes"/>,
    /// and records the matching events in the outbox, all in one transaction (Chapter 7,
    /// "The news BrightHome publishes"). Applies only if the order's revision is still
    /// <paramref name="expectedRevision"/>; increases it by one. Returns false, changing
    /// nothing, if the order has moved on.
    /// </summary>
    Task<bool> TryTransitionAsync(string orderId, int expectedRevision, string newStatus,
        OrderChanges changes, IReadOnlyList<OutboxRecord> events, DateTimeOffset now, CancellationToken ct);
}
