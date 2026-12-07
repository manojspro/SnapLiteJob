using System.Diagnostics.CodeAnalysis;
namespace SnapLiteJob;

/// <summary>
/// Primary entry point for enqueueing immediate and delayed background jobs into SnapLiteJob.
/// </summary>
[SuppressMessage(
    "Naming",
    "CA1711:Identifiers should not have incorrect suffix",
    Justification = "Represents a background job queue abstraction rather than a collection type.")]
public interface ISnapJobQueue
{
    /// <summary>
    /// Gets the approximate number of immediate jobs currently waiting in the bounded channel.
    /// </summary>
    int QueuedCount { get; }

    /// <summary>
    /// Gets the number of delayed jobs currently awaiting their scheduled execution time.
    /// </summary>
    int DelayedCount { get; }

    /// <summary>
    /// Enqueues an inline delegate job for background execution.
    /// </summary>
    /// <param name="workItem">The asynchronous work item receiving a fresh scoped <see cref="IServiceProvider"/>.</param>
    /// <param name="options">Optional per-job overrides for naming, retries, and timeout.</param>
    /// <param name="cancellationToken">Cancels waiting for queue capacity if the channel is full.</param>
    /// <returns>The assigned <see cref="SnapJobId"/>.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="workItem"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException">Thrown when SnapLiteJob is shutting down.</exception>
    ValueTask<SnapJobId> EnqueueAsync(
        Func<IServiceProvider, CancellationToken, Task> workItem,
        SnapJobOptions? options = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Attempts to enqueue an inline delegate job synchronously without waiting for channel capacity.
    /// </summary>
    /// <param name="workItem">The asynchronous work item receiving a fresh scoped <see cref="IServiceProvider"/>.</param>
    /// <param name="jobId">When this method returns <see langword="true"/>, contains the assigned <see cref="SnapJobId"/>.</param>
    /// <param name="options">Optional per-job overrides for naming, retries, and timeout.</param>
    /// <returns><see langword="true"/> if the job was accepted; <see langword="false"/> if the queue is full or shutting down.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="workItem"/> is <see langword="null"/>.</exception>
    bool TryEnqueue(
        Func<IServiceProvider, CancellationToken, Task> workItem,
        out SnapJobId jobId,
        SnapJobOptions? options = null);

    /// <summary>
    /// Enqueues a strongly typed job payload to be handled by a registered <see cref="ISnapJob{TPayload}"/>.
    /// </summary>
    /// <typeparam name="TPayload">The job payload type.</typeparam>
    /// <param name="payload">The payload instance to process.</param>
    /// <param name="options">Optional per-job overrides for naming, retries, and timeout.</param>
    /// <param name="cancellationToken">Cancels waiting for queue capacity if the channel is full.</param>
    /// <returns>The assigned <see cref="SnapJobId"/>.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="payload"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException">Thrown when SnapLiteJob is shutting down.</exception>
    ValueTask<SnapJobId> EnqueueAsync<TPayload>(
        TPayload payload,
        SnapJobOptions? options = null,
        CancellationToken cancellationToken = default)
        where TPayload : notnull;

    /// <summary>
    /// Attempts to enqueue a strongly typed job payload synchronously without waiting for channel capacity.
    /// </summary>
    /// <typeparam name="TPayload">The job payload type.</typeparam>
    /// <param name="payload">The payload instance to process.</param>
    /// <param name="jobId">When this method returns <see langword="true"/>, contains the assigned <see cref="SnapJobId"/>.</param>
    /// <param name="options">Optional per-job overrides for naming, retries, and timeout.</param>
    /// <returns><see langword="true"/> if the job was accepted; <see langword="false"/> if the queue is full or shutting down.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="payload"/> is <see langword="null"/>.</exception>
    bool TryEnqueue<TPayload>(
        TPayload payload,
        out SnapJobId jobId,
        SnapJobOptions? options = null)
        where TPayload : notnull;

    /// <summary>
    /// Schedules an inline delegate job to be enqueued after the specified <paramref name="delay"/>.
    /// </summary>
    /// <param name="delay">How long to wait before dispatching the job. Non-positive values enqueue immediately.</param>
    /// <param name="workItem">The asynchronous work item receiving a fresh scoped <see cref="IServiceProvider"/>.</param>
    /// <param name="options">Optional per-job overrides for naming, retries, and timeout.</param>
    /// <param name="cancellationToken">Cancels immediate enqueueing if <paramref name="delay"/> is non-positive.</param>
    /// <returns>The assigned <see cref="SnapJobId"/>.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="workItem"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException">Thrown when SnapLiteJob is shutting down or delayed capacity is exceeded.</exception>
    ValueTask<SnapJobId> ScheduleAsync(
        TimeSpan delay,
        Func<IServiceProvider, CancellationToken, Task> workItem,
        SnapJobOptions? options = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Schedules a strongly typed job payload to be enqueued after the specified <paramref name="delay"/>.
    /// </summary>
    /// <typeparam name="TPayload">The job payload type.</typeparam>
    /// <param name="delay">How long to wait before dispatching the job. Non-positive values enqueue immediately.</param>
    /// <param name="payload">The payload instance to process.</param>
    /// <param name="options">Optional per-job overrides for naming, retries, and timeout.</param>
    /// <param name="cancellationToken">Cancels immediate enqueueing if <paramref name="delay"/> is non-positive.</param>
    /// <returns>The assigned <see cref="SnapJobId"/>.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="payload"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException">Thrown when SnapLiteJob is shutting down or delayed capacity is exceeded.</exception>
    ValueTask<SnapJobId> ScheduleAsync<TPayload>(
        TimeSpan delay,
        TPayload payload,
        SnapJobOptions? options = null,
        CancellationToken cancellationToken = default)
        where TPayload : notnull;

    /// <summary>
    /// Schedules an inline delegate job to be enqueued at a specific UTC or offset timestamp.
    /// </summary>
    /// <param name="runAt">The target execution time. Past or current timestamps enqueue immediately.</param>
    /// <param name="workItem">The asynchronous work item receiving a fresh scoped <see cref="IServiceProvider"/>.</param>
    /// <param name="options">Optional per-job overrides for naming, retries, and timeout.</param>
    /// <param name="cancellationToken">Cancels immediate enqueueing if <paramref name="runAt"/> is due now.</param>
    /// <returns>The assigned <see cref="SnapJobId"/>.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="workItem"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException">Thrown when SnapLiteJob is shutting down or delayed capacity is exceeded.</exception>
    ValueTask<SnapJobId> ScheduleAsync(
        DateTimeOffset runAt,
        Func<IServiceProvider, CancellationToken, Task> workItem,
        SnapJobOptions? options = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Schedules a strongly typed job payload to be enqueued at a specific UTC or offset timestamp.
    /// </summary>
    /// <typeparam name="TPayload">The job payload type.</typeparam>
    /// <param name="runAt">The target execution time. Past or current timestamps enqueue immediately.</param>
    /// <param name="payload">The payload instance to process.</param>
    /// <param name="options">Optional per-job overrides for naming, retries, and timeout.</param>
    /// <param name="cancellationToken">Cancels immediate enqueueing if <paramref name="runAt"/> is due now.</param>
    /// <returns>The assigned <see cref="SnapJobId"/>.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="payload"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException">Thrown when SnapLiteJob is shutting down or delayed capacity is exceeded.</exception>
    ValueTask<SnapJobId> ScheduleAsync<TPayload>(
        DateTimeOffset runAt,
        TPayload payload,
        SnapJobOptions? options = null,
        CancellationToken cancellationToken = default)
        where TPayload : notnull;
}
