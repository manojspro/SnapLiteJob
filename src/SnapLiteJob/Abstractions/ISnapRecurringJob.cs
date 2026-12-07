namespace SnapLiteJob;

/// <summary>
/// Defines a strongly typed recurring background job executed on a periodic interval.
/// </summary>
public interface ISnapRecurringJob
{
    /// <summary>
    /// Executes one scheduled run of the recurring job.
    /// </summary>
    /// <param name="cancellationToken">A token triggered on per-job timeout or forceful host shutdown</param>
    /// <returns>A task representing the asynchronous job execution</returns>
    Task ExecuteAsync(CancellationToken cancellationToken);
}
