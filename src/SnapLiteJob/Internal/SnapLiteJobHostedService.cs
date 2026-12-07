using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace SnapLiteJob;

internal sealed class SnapLiteJobHostedService : IHostedService, IDisposable
{
    private readonly SnapJobQueue _queue;
    private readonly SnapJobExecutor _executor;
    private readonly SnapLiteJobOptions _options;
    private readonly List<RecurringJobRegistration> _recurringJobs;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<SnapLiteJobHostedService> _logger;

    private CancellationTokenSource? _acceptingCts;
    private CancellationTokenSource? _executionCts;
    private List<Task>? _backgroundTasks;
    private bool _disposed;

    public SnapLiteJobHostedService(
        SnapJobQueue queue,
        SnapJobExecutor executor,
        IOptions<SnapLiteJobOptions> options,
        IEnumerable<RecurringJobRegistration> recurringJobs,
        ILogger<SnapLiteJobHostedService> logger,
        TimeProvider? timeProvider = null)
    {
        _queue = queue;
        _executor = executor;
        _options = options.Value;
        _recurringJobs = recurringJobs.ToList();
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    public Task StartAsync(CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        ValidateUniqueRecurringJobNames();

        _acceptingCts = new CancellationTokenSource();
        _executionCts = new CancellationTokenSource();

        var acceptingToken = _acceptingCts.Token;
        var executionToken = _executionCts.Token;

        _backgroundTasks = new List<Task>(_options.MaxConcurrency + 1 + _recurringJobs.Count);

        for (var i = 0; i < _options.MaxConcurrency; i++)
        {
            _backgroundTasks.Add(Task.Run(() => RunWorkerAsync(executionToken), CancellationToken.None));
        }

        _backgroundTasks.Add(Task.Run(() => _queue.RunDelayedSchedulerAsync(acceptingToken), CancellationToken.None));

        foreach (var recurring in _recurringJobs)
        {
            _backgroundTasks.Add(Task.Run(() => RunRecurringJobAsync(recurring, acceptingToken, executionToken), CancellationToken.None));
        }

        SnapLiteJobLogMessages.ServiceStarted(_logger, _options.MaxConcurrency, _options.QueueCapacity, _recurringJobs.Count);
        return Task.CompletedTask;
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_backgroundTasks is null || _acceptingCts is null || _executionCts is null)
        {
            return;
        }

        SnapLiteJobLogMessages.ServiceStopping(_logger, _options.ShutdownDrainTimeout.TotalMilliseconds);

        // 1. Reject new jobs and stop scheduling delayed/recurring triggers.
        _queue.BeginShutdown();
        await _acceptingCts.CancelAsync().ConfigureAwait(false);

        var allTasks = Task.WhenAll(_backgroundTasks);

        if (_options.ShutdownDrainTimeout == TimeSpan.Zero)
        {
            await _executionCts.CancelAsync().ConfigureAwait(false);
            await AwaitAllQuietlyAsync(allTasks).ConfigureAwait(false);
            return;
        }

        // 2. Drain queued and in-flight jobs up to ShutdownDrainTimeout (or host shutdown cancellation).
        using var drainTimeoutCts = new CancellationTokenSource(_options.ShutdownDrainTimeout, _timeProvider);
        using var linkedDrainCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, drainTimeoutCts.Token);

        var drainWaitTask = Task.Delay(Timeout.InfiniteTimeSpan, _timeProvider, linkedDrainCts.Token);
        var completed = await Task.WhenAny(allTasks, drainWaitTask).ConfigureAwait(false);

        if (completed == allTasks)
        {
            await linkedDrainCts.CancelAsync().ConfigureAwait(false);
            await AwaitAllQuietlyAsync(allTasks).ConfigureAwait(false);
            SnapLiteJobLogMessages.ServiceDrainedCleanly(_logger);
            return;
        }

        // 3. Drain window expired — request cooperative cancellation for remaining work.
        SnapLiteJobLogMessages.ServiceDrainTimedOut(_logger, _options.ShutdownDrainTimeout.TotalMilliseconds);
        await _executionCts.CancelAsync().ConfigureAwait(false);
        await AwaitAllQuietlyAsync(allTasks).ConfigureAwait(false);
    }

    private void ValidateUniqueRecurringJobNames()
    {
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var job in _recurringJobs)
        {
            if (!seen.Add(job.Name))
            {
                throw new InvalidOperationException($"Duplicate recurring job name '{job.Name}' registered with SnapLiteJob.");
            }
        }
    }

    private async Task RunWorkerAsync(CancellationToken executionToken)
    {
        try
        {
            await foreach (var workItem in _queue.Reader.ReadAllAsync(executionToken).ConfigureAwait(false))
            {
                await _executor.ExecuteAsync(workItem, executionToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (executionToken.IsCancellationRequested)
        {
            // Expected when drain timeout expires and cooperative cancellation is signaled.
        }
    }

    private async Task RunRecurringJobAsync(
        RecurringJobRegistration registration,
        CancellationToken acceptingToken,
        CancellationToken executionToken)
    {
        try
        {
            if (registration.Options.RunOnStartup && !acceptingToken.IsCancellationRequested)
            {
                await ExecuteRecurringTickAsync(registration, executionToken).ConfigureAwait(false);
            }

            using var timer = new PeriodicTimer(registration.Interval, _timeProvider);
            while (await timer.WaitForNextTickAsync(acceptingToken).ConfigureAwait(false))
            {
                await ExecuteRecurringTickAsync(registration, executionToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (acceptingToken.IsCancellationRequested || executionToken.IsCancellationRequested)
        {
            // Expected during graceful host shutdown.
        }
    }

    private Task ExecuteRecurringTickAsync(RecurringJobRegistration registration, CancellationToken executionToken)
    {
        var workItem = new SnapWorkItem(
            SnapJobId.NewId(),
            registration.Name,
            registration.ExecuteAsync,
            registration.JobOptions,
            _timeProvider.GetUtcNow());

        return _executor.ExecuteAsync(workItem, executionToken);
    }

    private static async Task AwaitAllQuietlyAsync(Task task)
    {
        try
        {
            await task.ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Cooperative shutdown cancellation.
        }
    }

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        _acceptingCts?.Dispose();
        _executionCts?.Dispose();
    }
}
