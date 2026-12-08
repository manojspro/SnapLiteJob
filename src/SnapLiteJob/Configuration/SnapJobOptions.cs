namespace SnapLiteJob;
/// <summary>
/// Per-job execution overrides. Ant property left <see langword="null"/> inherits the global default from <see cref="SnapLiteJobOptions"/>.
/// </summary>
public sealed class SnapJobOptions
{
    /// <summary>
    /// Gets or sets a human-readable job name used in logs, metrics, and dead-letter contexts.
    /// </summary>
    public string? JobName { get; set; }
    /// <summary>
    /// Gets or sets the maximum retry attempts for this job. Must be non-negative if specified.
    /// </summary>
    public int? MaxRetries { get; set; }
    /// <summary>
    /// Gets or sets the base backoff delay for this job. Must be positive if specified.
    /// </summary>
    public TimeSpan? RetryBaseDelay { get; set; }
    /// <summary>
    /// Gets or sets the maximum backoff delay cap for this job. Must be positive if specified.
    /// </summary>
    public TimeSpan? MaxRetryDelay { get; set; }
    /// <summary>
    /// Gets or sets the per-attempt execution timeout for this job. Must be positive if specified.
    /// </summary>
    public TimeSpan? Timeout { get; set; }
    internal void Validate()
    {
        if (MaxRetries.HasValue)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(MaxRetries.Value, nameof(MaxRetries));
        }

        if (RetryBaseDelay.HasValue && RetryBaseDelay.Value <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(RetryBaseDelay), "RetryBaseDelay must be greater than TimeSpan.Zero.");
        }

        if (MaxRetryDelay.HasValue && MaxRetryDelay.Value <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxRetryDelay), "MaxRetryDelay must be greater than TimeSpan.Zero.");
        }

        if (RetryBaseDelay.HasValue && MaxRetryDelay.HasValue && MaxRetryDelay.Value < RetryBaseDelay.Value)
        {
            throw new ArgumentOutOfRangeException(nameof(MaxRetryDelay), "MaxRetryDelay must be greater than or equal to RetryBaseDelay.");
        }

        if (Timeout.HasValue && Timeout.Value <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(Timeout), "Timeout must be greater than TimeSpan.Zero.");
        }
    }
}
