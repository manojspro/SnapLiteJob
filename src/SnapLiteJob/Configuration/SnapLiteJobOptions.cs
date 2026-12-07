using System.Threading.Channels;
namespace SnapLiteJob;
/// <summary>
/// Global configuration options for SnapLiteJob worker concurrency, backpressure, retries, timeouts, and shutdown draining.
/// </summary>
public sealed class SnapLiteJobOptions
{
    /// <summary>
    /// Gets or sets the maximum number of background worker tasks executing jobs concurrently.
    /// Defaults to <see cref="Environment.ProcessorCount" />
    /// </summary>
    public int MaxConcurrency { get; set; } = Environment.ProcessorCount;
    /// <summary>
    /// Gets or sets the maximum number of immediate jobs buffered in the bounded channel.
    /// Defaults to <c>1,000</c>
    /// </summary>
    public int QueueCapacity { get; set; } = 1_000;
    /// <summary>
    /// Gets or sets the maximum number of delayed jobs allowed in the in-memory scheduler simultaneously.
    /// Defaults to <c>10,000</c>
    /// </summary>
    public int MaxDelayedJobs { get; set; } = 10_000;
    /// <summary>
    /// Gets or sets the backpressuer behavior when the bounded channel reachos <see cref="QueueCapacity"/>>
    /// </summary>
    /// <value></value>
    public BoundedChannelFullMode FullMode { get; set; } = BoundedChannelFullMode.Wait;
    /// <summary>
    /// Gets or sets the default number of retry attempts after an initial failure.
    /// Defaults to <c>3</c>. Set to <c>0</c> to disable retries by default.
    /// </summary>
    public int DefaultMaxRetries { get; set; } = 3;
    /// <summary>
    /// Gets or sets the base delay used for exponential backoff before the first retry.
    /// Defaults to <c>1 second</c>
    /// </summary>
    public TimeSpan DefaultRetryBaseDelay { get; set; } = TimeSpan.FromSeconds(1);
    /// <summary>
    /// Gets or sets the maximum backoff delay cap applied to exponential retries.
    /// Defaults to <c>30 seconds</c>
    /// </summary>
    public TimeSpan DefaultMaxRetryDelay { get; set; } = TimeSpan.FromSeconds(30);
    /// <summary>
    /// Gets or sets a value indicating whether equal jitter is applied to retry delays to prevent thundering herds.
    /// Defaults to <see langword="true" />
    /// </summary>
    public bool UseRetryJitter { get; set; } = true;
    /// <summary>
    /// Gets or sets an optional default per-attempt execution timeout applied when a job does not secify its own timeout.
    /// Defaults to <see langword="null" /> (no timeout).
    /// </summary>
    public TimeSpan? DefaultJobTimeout { get; set; }
    /// <summary>
    /// Gets or sets the maximum time to wait for queued and in-flight jobs to drain gracefully on host shutdown.
    /// Defaults to <c>30 seconds </c>
    /// </summary>
    public TimeSpan ShutdownDrainTimeout { get; set; } = TimeSpan.FromSeconds(30);
    /// <summary>
    /// Gets or sets an optional inline callback invoked when a job permanently fail after all retry attempts.
    /// Runs alongside any registered <see cref="ISnapDeadLetterHandler"/> services in isolations.
    /// </summary>
    public Func<SnapDeadLetterContext, CancellationToken, Task>? OnDeadLetterAsync { get; set; }

}
