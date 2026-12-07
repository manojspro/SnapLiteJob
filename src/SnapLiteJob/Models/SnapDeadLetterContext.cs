namespace SnapLiteJob;

/// <summary>
/// Provides diagnostic context when a background job permanently fails after exhausting all retry attempts.
/// </summary>
/// <param name="JobId">The unique identifier of the failed job.</param>
/// <param name="JobName">The logical name of the failed job.</param>
/// <param name="AttemptsMade">Total number of execution attempts performed before moving to dead-letter.</param>
/// <param name="Exception">The final unhandled exception thrown by the job.</param>
/// <param name="EnqueuedAt">The UTC timestamp when the job was initially enqueued or triggered.</param>
/// <param name="FailedAt">The UTC timestamp when the final attempt failed.</param>
public sealed record SnapDeadLetterContext(SnapJobId JobId, string JobName, int AttemptsMade, Exception Exception, DateTimeOffset EnqueuedAt, DateTimeOffset FailedAt);
