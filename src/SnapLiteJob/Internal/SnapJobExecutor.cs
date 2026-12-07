using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace SnapLiteJob;

internal sealed class SnapJobExecutor
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly SnapLiteJobOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly SnapLiteJobDiagnostics _diagnostics;
    private readonly ILogger<SnapJobExecutor> _logger;

    public SnapJobExecutor(
        IServiceScopeFactory scopeFactory,
        IOptions<SnapLiteJobOptions> options,
        SnapLiteJobDiagnostics diagnostics,
        ILogger<SnapJobExecutor> logger,
        TimeProvider? timeProvider = null)
    {
        _scopeFactory = scopeFactory;
        _options = options.Value;
        _diagnostics = diagnostics;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    public async Task ExecuteAsync(SnapWorkItem workItem, CancellationToken executionToken)
    {
        var maxRetries = workItem.Options?.MaxRetries ?? _options.DefaultMaxRetries;
        var maxAttempts = maxRetries + 1;
        var baseDelay = workItem.Options?.RetryBaseDelay ?? _options.DefaultRetryBaseDelay;
        var maxDelay = workItem.Options?.MaxRetryDelay ?? _options.DefaultMaxRetryDelay;
        var timeout = workItem.Options?.Timeout ?? _options.DefaultJobTimeout;

        var overallStart = _timeProvider.GetTimestamp();
        Exception? lastException = null;
        var attemptsMade = 0;

        _diagnostics.RecordWorkerStarted();
        try
        {
            for (var attempt = 1; attempt <= maxAttempts; attempt++)
            {
                if (executionToken.IsCancellationRequested)
                {
                    SnapLiteJobLogMessages.JobCancelledByShutdown(_logger, workItem.JobName, workItem.Id.Value);
                    return;
                }

                attemptsMade = attempt;
                var attemptStart = _timeProvider.GetTimestamp();

                try
                {
                    await ExecuteAttemptAsync(workItem, timeout, executionToken).ConfigureAwait(false);

                    var elapsedMs = _timeProvider.GetElapsedTime(attemptStart).TotalMilliseconds;
                    _diagnostics.RecordCompleted(workItem.JobName, elapsedMs);
                    SnapLiteJobLogMessages.JobCompleted(_logger, workItem.JobName, workItem.Id.Value, elapsedMs, attempt);
                    return;
                }
                catch (OperationCanceledException) when (executionToken.IsCancellationRequested)
                {
                    SnapLiteJobLogMessages.JobCancelledByShutdown(_logger, workItem.JobName, workItem.Id.Value);
                    return;
                }
                catch (Exception ex)
                {
                    lastException = ex;

                    if (attempt < maxAttempts)
                    {
                        var delay = RetryDelayCalculator.Calculate(attempt, baseDelay, maxDelay, _options.UseRetryJitter);
                        _diagnostics.RecordRetry(workItem.JobName);
                        SnapLiteJobLogMessages.JobRetrying(_logger, ex, workItem.JobName, workItem.Id.Value, attempt, maxAttempts, delay.TotalMilliseconds);

                        try
                        {
                            await Task.Delay(delay, _timeProvider, executionToken).ConfigureAwait(false);
                        }
                        catch (OperationCanceledException) when (executionToken.IsCancellationRequested)
                        {
                            SnapLiteJobLogMessages.JobCancelledByShutdown(_logger, workItem.JobName, workItem.Id.Value);
                            return;
                        }
                    }
                }
            }

            if (lastException is not null)
            {
                var totalElapsedMs = _timeProvider.GetElapsedTime(overallStart).TotalMilliseconds;
                _diagnostics.RecordFailed(workItem.JobName, totalElapsedMs);
                SnapLiteJobLogMessages.JobPermanentlyFailed(_logger, lastException, workItem.JobName, workItem.Id.Value, attemptsMade);

                var deadLetterContext = new SnapDeadLetterContext(
                    workItem.Id,
                    workItem.JobName,
                    attemptsMade,
                    lastException,
                    workItem.EnqueuedAt,
                    _timeProvider.GetUtcNow());

                await InvokeDeadLetterHandlersAsync(deadLetterContext, executionToken).ConfigureAwait(false);
            }
        }
        finally
        {
            _diagnostics.RecordWorkerStopped();
        }
    }

    private async Task ExecuteAttemptAsync(SnapWorkItem workItem, TimeSpan? timeout, CancellationToken executionToken)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();

        if (!timeout.HasValue)
        {
            await workItem.ExecuteAsync(scope.ServiceProvider, executionToken).ConfigureAwait(false);
            return;
        }

        using var timeoutCts = new CancellationTokenSource(timeout.Value, _timeProvider);
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(executionToken, timeoutCts.Token);

        try
        {
            await workItem.ExecuteAsync(scope.ServiceProvider, linkedCts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException ex) when (timeoutCts.IsCancellationRequested && !executionToken.IsCancellationRequested)
        {
            throw new TimeoutException(
                $"Job '{workItem.JobName}' ({workItem.Id.Value}) timed out after {timeout.Value}.",
                ex);
        }
    }

    private async Task InvokeDeadLetterHandlersAsync(SnapDeadLetterContext context, CancellationToken cancellationToken)
    {
        try
        {
            await using var dlqScope = _scopeFactory.CreateAsyncScope();
            var handlers = dlqScope.ServiceProvider.GetServices<ISnapDeadLetterHandler>();

            foreach (var handler in handlers)
            {
                try
                {
                    await handler.HandleAsync(context, cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
                {
                    SnapLiteJobLogMessages.DeadLetterHandlerFailed(
                        _logger,
                        ex,
                        handler.GetType().Name,
                        context.JobName,
                        context.JobId.Value);
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            SnapLiteJobLogMessages.DeadLetterHandlerFailed(
                _logger,
                ex,
                nameof(ISnapDeadLetterHandler),
                context.JobName,
                context.JobId.Value);
        }

        var inlineHandler = _options.OnDeadLetterAsync;
        if (inlineHandler is not null)
        {
            try
            {
                await inlineHandler(context, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                SnapLiteJobLogMessages.DeadLetterHandlerFailed(
                    _logger,
                    ex,
                    nameof(SnapLiteJobOptions.OnDeadLetterAsync),
                    context.JobName,
                    context.JobId.Value);
            }
        }
    }
}
