using Microsoft.Extensions.Logging;

namespace SnapLiteJob;

internal static partial class SnapLiteJobLogMessages
{
    [LoggerMessage(
        EventId = 1001,
        Level = LogLevel.Information,
        Message = "SnapLiteJob started with {MaxConcurrency} worker(s), queue capacity {QueueCapacity}, and {RecurringJobCount} recurring job(s).")]
    public static partial void ServiceStarted(ILogger logger, int maxConcurrency, int queueCapacity, int recurringJobCount);

    [LoggerMessage(
        EventId = 1002,
        Level = LogLevel.Information,
        Message = "SnapLiteJob shutting down. Draining remaining jobs for up to {DrainTimeoutMs} ms.")]
    public static partial void ServiceStopping(ILogger logger, double drainTimeoutMs);

    [LoggerMessage(
        EventId = 1003,
        Level = LogLevel.Information,
        Message = "SnapLiteJob drained all queued and in-flight jobs cleanly.")]
    public static partial void ServiceDrainedCleanly(ILogger logger);

    [LoggerMessage(
        EventId = 1004,
        Level = LogLevel.Warning,
        Message = "SnapLiteJob drain timeout ({DrainTimeoutMs} ms) elapsed. Requesting cooperative cancellation for remaining jobs.")]
    public static partial void ServiceDrainTimedOut(ILogger logger, double drainTimeoutMs);

    [LoggerMessage(
        EventId = 1005,
        Level = LogLevel.Debug,
        Message = "Enqueued job '{JobName}' ({JobId}).")]
    public static partial void JobEnqueued(ILogger logger, string jobName, string jobId);

    [LoggerMessage(
        EventId = 1006,
        Level = LogLevel.Debug,
        Message = "Scheduled delayed job '{JobName}' ({JobId}) for {DueAt:O}.")]
    public static partial void JobScheduled(ILogger logger, string jobName, string jobId, DateTimeOffset dueAt);

    [LoggerMessage(
        EventId = 1007,
        Level = LogLevel.Debug,
        Message = "Job '{JobName}' ({JobId}) completed in {DurationMs:F2} ms on attempt {Attempt}.")]
    public static partial void JobCompleted(ILogger logger, string jobName, string jobId, double durationMs, int attempt);

    [LoggerMessage(
        EventId = 1008,
        Level = LogLevel.Warning,
        Message = "Job '{JobName}' ({JobId}) failed on attempt {Attempt}/{MaxAttempts}. Retrying in {DelayMs:F0} ms.")]
    public static partial void JobRetrying(ILogger logger, Exception exception, string jobName, string jobId, int attempt, int maxAttempts, double delayMs);

    [LoggerMessage(
        EventId = 1009,
        Level = LogLevel.Error,
        Message = "Job '{JobName}' ({JobId}) permanently failed after {AttemptsMade} attempt(s).")]
    public static partial void JobPermanentlyFailed(ILogger logger, Exception exception, string jobName, string jobId, int attemptsMade);

    [LoggerMessage(
        EventId = 1010,
        Level = LogLevel.Error,
        Message = "Dead-letter handler '{HandlerName}' threw an unhandled exception while processing failed job '{JobName}' ({JobId}).")]
    public static partial void DeadLetterHandlerFailed(ILogger logger, Exception exception, string handlerName, string jobName, string jobId);

    [LoggerMessage(
        EventId = 1011,
        Level = LogLevel.Warning,
        Message = "Job '{JobName}' ({JobId}) was cancelled due to host shutdown.")]
    public static partial void JobCancelledByShutdown(ILogger logger, string jobName, string jobId);
}
