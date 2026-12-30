namespace BrightHome.Orders;

/// <summary>A capture request. The idempotency key, such as BH1042-PAYMENT-1, makes a repeat safe.</summary>
public sealed record CaptureRequest(string IdempotencyKey, string AuthorizationId, long AmountMinor, string Currency);

public enum PaymentOutcome { Captured, Declined, NotFound, Unknown }

public sealed record PaymentResult(PaymentOutcome Outcome, string? CaptureId);

/// <summary>
/// The payment provider's contract as BrightHome's team confirmed it (Chapter 9, "When
/// payment goes quiet"): a second capture with the same idempotency key and details
/// returns the first result instead of capturing again, and the result can be looked up
/// by that key. In this project the provider is simulated; a real adapter would call the
/// provider's API behind this interface.
/// </summary>
public interface IPaymentProvider
{
    /// <exception cref="PaymentTimeoutException">No answer arrived. The capture may or may not have happened.</exception>
    Task<PaymentResult> CaptureAsync(CaptureRequest request, CancellationToken ct);

    /// <summary>What happened to the capture with this key: Captured, Declined, NotFound (never received), or Unknown.</summary>
    Task<PaymentResult> LookupAsync(string idempotencyKey, CancellationToken ct);

    /// <summary>Releases the hold on the customer's card (compensation when stock is unavailable).</summary>
    Task VoidAuthorizationAsync(string idempotencyKey, string authorizationId, CancellationToken ct);

    /// <summary>Returns captured money (compensation when the order cannot be fulfilled).</summary>
    Task RefundAsync(string idempotencyKey, string captureId, long amountMinor, CancellationToken ct);
}

/// <summary>An uncertain outcome (Chapter 2): the request may have been acted on.</summary>
public sealed class PaymentTimeoutException(string message) : Exception(message);

/// <summary>A temporary failure: the provider could not be reached at all.</summary>
public sealed class PaymentUnavailableException(string message) : Exception(message);

public static class Money
{
    /// <summary>
    /// Dollars to cents for the payment provider, which wants whole minor units (3122 for
    /// $31.22). TEACHING STAND-IN: correct only because the US dollar has two decimal places;
    /// Stage 9 reads the number of decimal places from a currency table (Chapter 10).
    /// </summary>
    public static long ToMinorUnits(decimal amount, string currency) =>
        currency == "USD" ? (long)decimal.Round(amount * 100m, 0, MidpointRounding.AwayFromZero)
                          : throw new NotSupportedException($"currency {currency} is not supported in this stage");
}
