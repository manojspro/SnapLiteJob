namespace SnapLiteJob;
/// <summary>
/// Handles background jobs that have permanently failed after exhausting all retry attempts.
/// </summary>
public interface ISnapDeadLetterHandler
{
    /// <summary>
    /// Processes a permanently failed job context(for example, persisting to a database or sending an alert)
    /// </summary>
    /// <param name="context">Details about the failed job, attempts made, and final exceptions.</param>
    /// <param name="cancellationToken">A token triggered if the host forces shutdown</param>
    /// <returns>A taks representing the asynchronous dead-letter handling operation</returns>
    Task HandleAsync(SnapDeadLetterContext context, CancellationToken cancellationToken);
}
