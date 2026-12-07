using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace SnapLiteJob;

internal sealed class SnapJobQueue : ISnapJobQueue
{
    private static readonly TimeSpan MaxDelayChunk = TimeSpan.FromDays(1);

    private readonly Channel<SnapWorkItem> _channel;
    private readonly SnapLiteJobOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly SnapLiteJobDiagnostics _diagnostics;
    private readonly ILogger<SnapJobQueue> _logger;

    private readonly object _scheduleLock = new();
    private readonly PriorityQueue<ScheduledWorkItem, (DateTimeOffset DueAt, long Sequence)> _delayedQueue = new();
    private long _sequence;
    private TaskCompletionSource? _scheduleWakeTcs;
    private volatile bool _isShuttingDown;

    public SnapJobQueue(
        IOptions<SnapLiteJobOptions> options,
        SnapLiteJobDiagnostics diagnostics,
        ILogger<SnapJobQueue> logger,
        TimeProvider? timeProvider = null)
    {
        _options = options.Value;
        _diagnostics = diagnostics;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;

        _channel = Channel.CreateBounded<SnapWorkItem>(new BoundedChannelOptions(_options.QueueCapacity)
        {
            FullMode = _options.FullMode,
            SingleReader = false,
            SingleWriter = false,
        });

        _diagnostics.RegisterQueueGauges(() => QueuedCount, () => DelayedCount);
    }

    public ChannelReader<SnapWorkItem> Reader => _channel.Reader;

    public int QueuedCount => _channel.Reader.CanCount ? _channel.Reader.Count : 0;

    public int DelayedCount
    {
        get
        {
            lock (_scheduleLock)
            {
                return _delayedQueue.Count;
            }
        }
    }

    public ValueTask<SnapJobId> EnqueueAsync(
        Func<IServiceProvider, CancellationToken, Task> workItem,
        SnapJobOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(workItem);
        options?.Validate();

        var item = CreateWorkItem(workItem, defaultName: "InlineJob", options);
        return EnqueueCoreAsync(item, cancellationToken);
    }

    public bool TryEnqueue(
        Func<IServiceProvider, CancellationToken, Task> workItem,
        out SnapJobId jobId,
        SnapJobOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(workItem);
        options?.Validate();

        var item = CreateWorkItem(workItem, defaultName: "InlineJob", options);
        return TryEnqueueCore(item, out jobId);
    }

    public ValueTask<SnapJobId> EnqueueAsync<TPayload>(
        TPayload payload,
        SnapJobOptions? options = null,
        CancellationToken cancellationToken = default)
        where TPayload : notnull
    {
        ArgumentNullException.ThrowIfNull(payload);
        options?.Validate();

        var item = CreateWorkItem(
            (sp, ct) => ExecuteTypedJobAsync(sp, payload, ct),
            defaultName: typeof(TPayload).Name,
            options);

        return EnqueueCoreAsync(item, cancellationToken);
    }

    public bool TryEnqueue<TPayload>(
        TPayload payload,
        out SnapJobId jobId,
        SnapJobOptions? options = null)
        where TPayload : notnull
    {
        ArgumentNullException.ThrowIfNull(payload);
        options?.Validate();

        var item = CreateWorkItem(
            (sp, ct) => ExecuteTypedJobAsync(sp, payload, ct),
            defaultName: typeof(TPayload).Name,
            options);

        return TryEnqueueCore(item, out jobId);
    }

    public ValueTask<SnapJobId> ScheduleAsync(
        TimeSpan delay,
        Func<IServiceProvider, CancellationToken, Task> workItem,
        SnapJobOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(workItem);
        options?.Validate();

        if (delay <= TimeSpan.Zero)
        {
            return EnqueueAsync(workItem, options, cancellationToken);
        }

        var item = CreateWorkItem(workItem, defaultName: "InlineJob", options);
        var dueAt = _timeProvider.GetUtcNow().Add(delay);
        return ScheduleCore(item, dueAt);
    }

    public ValueTask<SnapJobId> ScheduleAsync<TPayload>(
        TimeSpan delay,
        TPayload payload,
        SnapJobOptions? options = null,
        CancellationToken cancellationToken = default)
        where TPayload : notnull
    {
        ArgumentNullException.ThrowIfNull(payload);
        options?.Validate();

        if (delay <= TimeSpan.Zero)
        {
            return EnqueueAsync(payload, options, cancellationToken);
        }

        var item = CreateWorkItem(
            (sp, ct) => ExecuteTypedJobAsync(sp, payload, ct),
            defaultName: typeof(TPayload).Name,
            options);

        var dueAt = _timeProvider.GetUtcNow().Add(delay);
        return ScheduleCore(item, dueAt);
    }

    public ValueTask<SnapJobId> ScheduleAsync(
        DateTimeOffset runAt,
        Func<IServiceProvider, CancellationToken, Task> workItem,
        SnapJobOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(workItem);
        options?.Validate();

        var delay = runAt - _timeProvider.GetUtcNow();
        return ScheduleAsync(delay, workItem, options, cancellationToken);
    }

    public ValueTask<SnapJobId> ScheduleAsync<TPayload>(
        DateTimeOffset runAt,
        TPayload payload,
        SnapJobOptions? options = null,
        CancellationToken cancellationToken = default)
        where TPayload : notnull
    {
        ArgumentNullException.ThrowIfNull(payload);
        options?.Validate();

        var delay = runAt - _timeProvider.GetUtcNow();
        return ScheduleAsync(delay, payload, options, cancellationToken);
    }

    internal void BeginShutdown()
    {
        TaskCompletionSource? wakeTcs;
        lock (_scheduleLock)
        {
            _isShuttingDown = true;
            wakeTcs = _scheduleWakeTcs;
            _scheduleWakeTcs = null;
        }

        wakeTcs?.TrySetResult();
        _channel.Writer.TryComplete();
    }

    internal async Task RunDelayedSchedulerAsync(CancellationToken acceptingToken)
    {
        try
        {
            while (!acceptingToken.IsCancellationRequested)
            {
                SnapWorkItem? dueItem = null;
                TimeSpan? waitDelay = null;
                TaskCompletionSource? wakeTcs = null;

                lock (_scheduleLock)
                {
                    if (_delayedQueue.Count == 0)
                    {
                        _scheduleWakeTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        wakeTcs = _scheduleWakeTcs;
                    }
                    else
                    {
                        var next = _delayedQueue.Peek();
                        var now = _timeProvider.GetUtcNow();

                        if (next.DueAt <= now)
                        {
                            dueItem = _delayedQueue.Dequeue().WorkItem;
                        }
                        else
                        {
                            var remaining = next.DueAt - now;
                            waitDelay = remaining > MaxDelayChunk ? MaxDelayChunk : remaining;
                            _scheduleWakeTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                            wakeTcs = _scheduleWakeTcs;
                        }
                    }
                }

                if (dueItem is not null)
                {
                    try
                    {
                        await _channel.Writer.WriteAsync(dueItem, acceptingToken).ConfigureAwait(false);
                    }
                    catch (ChannelClosedException)
                    {
                        return;
                    }

                    continue;
                }

                if (!waitDelay.HasValue)
                {
                    await wakeTcs!.Task.WaitAsync(acceptingToken).ConfigureAwait(false);
                    continue;
                }

                using var delayCts = CancellationTokenSource.CreateLinkedTokenSource(acceptingToken);
                var delayTask = Task.Delay(waitDelay.Value, _timeProvider, delayCts.Token);
                var wakeTask = wakeTcs!.Task;

                var completed = await Task.WhenAny(delayTask, wakeTask).ConfigureAwait(false);
                if (completed == wakeTask)
                {
                    await delayCts.CancelAsync().ConfigureAwait(false);
                }

                try
                {
                    await delayTask.ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (!acceptingToken.IsCancellationRequested)
                {
                    // Woken early by a newly scheduled item; timer is cleanly cancelled.
                }
            }
        }
        catch (OperationCanceledException) when (acceptingToken.IsCancellationRequested)
        {
            // Expected during graceful host shutdown.
        }
    }

    private SnapWorkItem CreateWorkItem(
        Func<IServiceProvider, CancellationToken, Task> executeAsync,
        string defaultName,
        SnapJobOptions? options)
    {
        var jobName = string.IsNullOrWhiteSpace(options?.JobName)
            ? defaultName
            : options.JobName.Trim();

        return new SnapWorkItem(
            SnapJobId.NewId(),
            jobName,
            executeAsync,
            options,
            _timeProvider.GetUtcNow());
    }

    private async ValueTask<SnapJobId> EnqueueCoreAsync(SnapWorkItem item, CancellationToken cancellationToken)
    {
        if (_isShuttingDown)
        {
            throw new InvalidOperationException("Cannot enqueue jobs because SnapLiteJob is shutting down.");
        }

        try
        {
            await _channel.Writer.WriteAsync(item, cancellationToken).ConfigureAwait(false);
        }
        catch (ChannelClosedException ex)
        {
            throw new InvalidOperationException("Cannot enqueue jobs because SnapLiteJob is shutting down.", ex);
        }

        _diagnostics.RecordEnqueued(item.JobName);
        SnapLiteJobLogMessages.JobEnqueued(_logger, item.JobName, item.Id.Value);
        return item.Id;
    }

    private bool TryEnqueueCore(SnapWorkItem item, out SnapJobId jobId)
    {
        if (_isShuttingDown || !_channel.Writer.TryWrite(item))
        {
            jobId = default;
            return false;
        }

        _diagnostics.RecordEnqueued(item.JobName);
        SnapLiteJobLogMessages.JobEnqueued(_logger, item.JobName, item.Id.Value);
        jobId = item.Id;
        return true;
    }

    private ValueTask<SnapJobId> ScheduleCore(SnapWorkItem item, DateTimeOffset dueAt)
    {
        TaskCompletionSource? wakeTcs = null;

        lock (_scheduleLock)
        {
            if (_isShuttingDown)
            {
                throw new InvalidOperationException("Cannot schedule jobs because SnapLiteJob is shutting down.");
            }

            if (_delayedQueue.Count >= _options.MaxDelayedJobs)
            {
                throw new InvalidOperationException(
                    $"Delayed job capacity ({_options.MaxDelayedJobs}) has been reached.");
            }

            var shouldWake = _delayedQueue.Count == 0 || dueAt < _delayedQueue.Peek().DueAt;
            var seq = ++_sequence;
            _delayedQueue.Enqueue(new ScheduledWorkItem(item, dueAt), (dueAt, seq));

            if (shouldWake && _scheduleWakeTcs is not null)
            {
                wakeTcs = _scheduleWakeTcs;
                _scheduleWakeTcs = null;
            }
        }

        wakeTcs?.TrySetResult();

        _diagnostics.RecordEnqueued(item.JobName);
        SnapLiteJobLogMessages.JobScheduled(_logger, item.JobName, item.Id.Value, dueAt);
        return ValueTask.FromResult(item.Id);
    }

    private static async Task ExecuteTypedJobAsync<TPayload>(
        IServiceProvider serviceProvider,
        TPayload payload,
        CancellationToken cancellationToken)
        where TPayload : notnull
    {
        var handler = serviceProvider.GetRequiredService<ISnapJob<TPayload>>();
        await handler.ExecuteAsync(payload, cancellationToken).ConfigureAwait(false);
    }

    private readonly record struct ScheduledWorkItem(SnapWorkItem WorkItem, DateTimeOffset DueAt);
}
