namespace SnapLiteJob;
/// <summary>
/// Configuration options for an individual recurring background job.
/// </summary>
public sealed class SnapRecurringJobOptions
{
    /// <summary>
    /// Gets or sets a value indicating whether the recurring job should run once immediatley on host startup
    /// beofre waiting for its firs periodic tick. Defaults to <see langword="false"/>.
    /// </summary>
    public bool RunOnStartup { get; set; }
    /// <summary>
    /// Gets or sets the maximum retry attempts per scheduled run. Inherits <see cref="SnapLiteJobOptions.DefaultMaxRetries"/> when <see langword = "null"/>.
    /// </summary>
    public int? MaxRetries { get; set; }
    /// <summary>
    /// Gets or sets the base backoff dealy for retries. Inherits <see cref="SnapLiteJobOptions.DefaultRetryBaseDelay"/> when <see langword="null"/>.
    /// </summary>
    public TimeSpan? RetryBaseDelay { get; set; }
    /// <summary>
    /// Gets or sets the maximum backoff delay cap for retries. Inherits <see cref="SnapLiteJobOptions.DefaultMaxRetryDelay"/> when <see langword="null"/>.
    /// </summary>
    public TimeSpan? MaxRetryDelay { get; set; }
    /// <summary>
    /// Gets or sets the pre-attempt timeout for each run. Inherits <see cref="SnapLiteJobOptions.DefaultJobTimeout"/> when <see langword="null"/>.
    /// </summary>
    public TimeSpan? TimeOut { get; set; }
    internal SnapJobOptions ToJobOptions(string jobName)
    {
        var jobOptions = new SnapJobOptions
        {
            JobName = jobName,
            MaxRetries = MaxRetries,
            RetryBaseDelay = RetryBaseDelay,
            MaxRetryDelay = MaxRetryDelay,
            Timeout = TimeOut,
        };
        jobOptions.Validate();
        return jobOptions;
    }
}
