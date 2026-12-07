namespace SnapLiteJob;

internal sealed class SnapWorkItem
{
    public SnapWorkItem(
        SnapJobId id,
        string jobName,
        Func<IServiceProvider, CancellationToken, Task> executeAsync,
        SnapJobOptions? options,
        DateTimeOffset enqueuedAt)
    {
        Id = id;
        JobName = jobName;
        ExecuteAsync = executeAsync;
        Options = options;
        EnqueuedAt = enqueuedAt;
    }

    public SnapJobId Id { get; }

    public string JobName { get; }

    public Func<IServiceProvider, CancellationToken, Task> ExecuteAsync { get; }

    public SnapJobOptions? Options { get; }

    public DateTimeOffset EnqueuedAt { get; }
}
