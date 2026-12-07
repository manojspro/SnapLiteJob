namespace SnapLiteJob;

/// <summary>
/// Defines a strongly typed background job handler that processes payloads of type <typeparamref name="TPayload"/>.
/// </summary>
/// <typeparam name="TPayload">The payload type passed to the job.</typeparam>
public interface ISnapJob<in TPayload>
    where TPayload : notnull
{
    /// <summary>
    /// Executes the background job asynchronously for the given <paramref name="payload"/>.
    /// </summary>
    /// <param name="payload">The strongly typed job payload.</param>
    /// <param name="cancellationToken">A token triggered on per-job timeout or forceful host shutdown.</param>
    /// <returns>A task representing the asynchronous job execution.</returns>
    Task ExecuteAsync(TPayload payload, CancellationToken cancellationToken);
}
