namespace BrightHome.Orders;

public enum WorkOutcome
{
    /// <summary>The work was done now.</summary>
    Done,
    /// <summary>The work had already been done; nothing more was needed.</summary>
    AlreadyDone,
    /// <summary>
    /// Nothing was done, and a person must look: for example, an order whose workflow
    /// failed before it recorded anything (Chapter 9, "When a workflow stops partway").
    /// The message is still deleted, because repeating it cannot help.
    /// </summary>
    NeedsRecovery,
    /// <summary>
    /// Deliberately not processed, for example a replayed event older than this consumer's
    /// duplicate protection (Chapter 13, "Replaying events safely"). The message is deleted.
    /// </summary>
    Refused,
}

/// <summary>
/// A failure that will happen again however often the message is retried, for example
/// an order that does not exist. The message should go to the dead-letter queue.
/// </summary>
public sealed class PermanentWorkException(string message) : Exception(message);

/// <summary>
/// Where alerts go. In AWS, a structured log line that a CloudWatch metric filter
/// counts, with an alarm on the count (Chapter 12). In the scenarios, a list.
/// </summary>
public interface IAlerts
{
    void Raise(string kind, string orderId, string detail);
}
