namespace SnapLiteJob;

internal sealed class RecurringJobRegistration
{
    public RecurringJobRegistration(
        string name,
        TimeSpan interval,
        Func<IServiceProvider, CancellationToken, Task> executeAsync,
        SnapRecurringJobOptions options)
    {
        Name = name;
        Interval = interval;
        ExecuteAsync = executeAsync;
        Options = options;
        JobOptions = options.ToJobOptions(name);
    }

    public string Name { get; }

    public TimeSpan Interval { get; }

    public Func<IServiceProvider, CancellationToken, Task> ExecuteAsync { get; }

    public SnapRecurringJobOptions Options { get; }

    public SnapJobOptions JobOptions { get; }
}
