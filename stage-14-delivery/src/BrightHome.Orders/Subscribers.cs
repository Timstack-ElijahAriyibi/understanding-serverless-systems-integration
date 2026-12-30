using System.Globalization;

namespace BrightHome.Orders;

/// <summary>Anything that handles messages from a subscriber's queue.</summary>
public interface IEventHandler
{
    Task<WorkOutcome> ProcessAsync(string messageBody, CancellationToken ct = default);
}

// ---------------------------------------------------------------- notifications

/// <summary>The customer application's answer to "how do we contact this customer?".</summary>
public interface ICustomerDirectory
{
    Task<string?> GetEmailAsync(string customerId, CancellationToken ct);
}

/// <summary>The email provider. Sending is an action in another company's system.</summary>
public interface IEmailSender
{
    Task SendAsync(string to, string subject, string body, string reference, CancellationToken ct);
}

/// <summary>The notifier's own record of what it has told each customer.</summary>
public interface INotificationLog
{
    /// <summary>The highest order revision a customer has been told about, or 0.</summary>
    Task<int> GetLastRevisionAsync(string orderId, CancellationToken ct);

    /// <summary>Records that the customer has been told about this revision (only ever raises it).</summary>
    Task RecordAsync(string orderId, int revision, string eventId, CancellationToken ct);
}

/// <summary>
/// The customer-notifications subscriber (Chapter 7, "Receiving carefully").
///  - Order: it remembers the highest revision it has acted on for each order and ignores
///    anything older, so "we have your order" never follows "your lamp is on its way".
///  - Repeats: a repeated event has a revision it has already acted on, so it is ignored.
///  - Send first, record second: a rare duplicate email is less harmful than a missing one.
/// Limitation, accepted for this book: the revision check orders news that arrives late, but
/// it does not order two emails being sent at the same moment. If two copies of the notifier
/// handle OrderReceived and OrderShipped concurrently, both can pass the check before either
/// records, and the emails may arrive in either order. A strict guarantee would need one
/// worker per order at a time, for example an SQS FIFO queue grouped by order reference.
/// </summary>
public sealed class CustomerNotifier(ICustomerDirectory customers, IEmailSender email, INotificationLog log) : IEventHandler
{
    /// <summary>How long the notifier remembers each order's highest revision (Chapter 7).</summary>
    public static readonly TimeSpan DuplicateProtection = TimeSpan.FromDays(60);

    private static readonly Dictionary<string, (string Subject, string Body)> Templates = new()
    {
        ["OrderReceived"] = ("We have your order {0}", "Thank you. We have received your order {0}. We will email you again when it is on its way."),
        ["StockUnavailable"] = ("About your order {0}", "We are sorry: the item in order {0} is out of stock. You have not been charged, and the hold on your card will be released."),
    };

    public async Task<WorkOutcome> ProcessAsync(string messageBody, CancellationToken ct = default)
    {
        var message = OrderEvents.Parse(messageBody);
        if (!Templates.TryGetValue(message.EventType, out var template)) return WorkOutcome.AlreadyDone;

        // A consumer with outside effects refuses replays by default (Chapter 13): a replayed
        // OrderReceived must never thank a customer again for an order from months ago.
        if (message.ReplayName is not null) return WorkOutcome.Refused;

        if (message.OrderRevision <= await log.GetLastRevisionAsync(message.OrderId, ct))
            return WorkOutcome.AlreadyDone; // repeated, or overtaken by newer news

        var to = await customers.GetEmailAsync(message.Detail.CustomerId, ct)
            ?? throw new PermanentWorkException($"no email address for customer {message.Detail.CustomerId}");

        await email.SendAsync(to, string.Format(CultureInfo.InvariantCulture, template.Subject, message.OrderId),
            string.Format(CultureInfo.InvariantCulture, template.Body, message.OrderId), message.EventId, ct);
        await log.RecordAsync(message.OrderId, message.OrderRevision, message.EventId, ct);
        return WorkOutcome.Done;
    }
}

// ---------------------------------------------------------------- reporting

/// <summary>The reporting team's own store.</summary>
public interface IReportingStore
{
    /// <summary>
    /// In one transaction: records the eventId as counted, only if it is not already, and
    /// adds each increment to its counter (for example units of LAMP01 in the 10:00 hour).
    /// Returns false, changing nothing, if the event had already been counted.
    /// </summary>
    Task<bool> TryCountOnceAsync(string eventId, IReadOnlyDictionary<string, int> increments, CancellationToken ct);
}

/// <summary>
/// The reporting subscriber (Chapter 7). It counts each event exactly once: recording the
/// eventId (with a conditional write, the technique from Chapter 4) and adding to the
/// counters happen in one transaction, so a crash can neither double-count nor lose a count.
/// </summary>
public sealed class ReportingWorker(IReportingStore store, TimeProvider clock) : IEventHandler
{
    /// <summary>How long reporting keeps its record of counted events (Chapter 7). The table's TTL removes them after this.</summary>
    public static readonly TimeSpan DuplicateProtection = TimeSpan.FromDays(30);

    public async Task<WorkOutcome> ProcessAsync(string messageBody, CancellationToken ct = default)
    {
        var message = OrderEvents.Parse(messageBody);

        // Reporting may accept a replay, because counting is safe to repeat while it still
        // remembers the event. An event older than that memory would be counted twice, so a
        // replay that old is refused: rebuild into a new table instead (Chapter 13).
        if (message.ReplayName is not null && clock.GetUtcNow() - message.OccurredAt > DuplicateProtection - TimeSpan.FromDays(1))
            return WorkOutcome.Refused;

        var hour = message.OccurredAt.ToString("yyyy-MM-ddTHH", CultureInfo.InvariantCulture);
        var increments = new Dictionary<string, int> { [$"EVENTS#{message.EventType}#{hour}"] = 1 };
        if (message.EventType == "OrderReceived")
        {
            increments[$"ORDERS#{hour}"] = 1;
            foreach (var line in message.Detail.Items)
                increments[$"UNITS#{line.ProductCode}#{hour}"] = line.Quantity;
        }
        return await store.TryCountOnceAsync(message.EventId, increments, ct) ? WorkOutcome.Done : WorkOutcome.AlreadyDone;
    }
}
