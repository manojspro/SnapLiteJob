using System.Diagnostics.Metrics;
namespace SnapLiteJob;
/// <summary>
/// Exposes OprnTelemetry and .NET Aspire metric identifiers and instruments for SnapLiteJob.
/// </summary>
public sealed class SnapLiteJobDiagnostics : IDisposable
{
    /// <summary>
    /// The <see cref="Meter"/> name emitted by SnapLiteJob. Pass this value to <c>AddMeter(SnapLiteJobDiagnostics.MeterName)</c>
    /// in OpenTelementry or .NET Aspire to collect all SnapLiteJob metrics.
    /// </summary>
    public const string MeterName = "SnapLiteJob";
    /// <summary>
    /// The semantic version reported by the SnapLiteJob <see cref="Meter"/>
    /// </summary>
    public const string MeterVersion = "1.0.0";

    private readonly Meter _meter;
    private readonly bool _ownsMeter;
    private readonly Counter<long> _enqueuedCounter;
    private readonly Counter<long> _completedCounter;
    private readonly Counter<long> _retriedCounter;
    private readonly Counter<long> _failedCounter;
    private readonly UpDownCounter<int> _activeWorkersCounter;
    private readonly Histogram<double> _jobDurationHistogram;
    private int _gaugesRegistered;

    internal SnapLiteJobDiagnostics(IMeterFactory? meterFactory = null)
    {
        if (meterFactory is not null)
        {
            _meter = meterFactory.Create(MeterName, MeterVersion);
            _ownsMeter = false;
        }
        else
        {
            _meter = new Meter(MeterName, MeterVersion);
            _ownsMeter = true;
        }
        _enqueuedCounter = _meter.CreateCounter<long>(
            name: "snaplitejob.jobs.enqueued",
            unit: "{job}",
            description: "Total number of jobs enqueued or scheduled."
        );
        _completedCounter = _meter.CreateCounter<long>(
            name: "snaplitejob.jobs.completed",
            unit: "{job}",
            description: "Total number of jobs that completed successfully."
        );
        _retriedCounter = _meter.CreateCounter<long>(
            name: "snaplitejob.jobs.retried",
            unit: "{retry}",
            description: "Total number of jobs retry attempts scheduled."
            );
        _failedCounter = _meter.CreateCounter<long>(
            name: "snaplitejob.jobs.failed",
            unit: "{job}",
            description: "Total number jobs that permanently failed and reached dead-letter handling."
        );
        _activeWorkersCounter = _meter.CreateUpDownCounter<int>(
            name: "snaplitejob.jobs.active",
            unit: "{worker}",
            description: "Number of workers currently executing a job."
        );
        _jobDurationHistogram = _meter.CreateHistogram<double>(
            name: "snaplitejob.job.duration",
            unit: "{ms}",
            description: "Duration of job executions in milliseconds."
        );

    }

    internal void RegisterQueueGauges(Func<int> getQueuedCount, Func<int> getDelayedCount)
    {
        if (Interlocked.Exchange(ref _gaugesRegistered, 1) != 0)
        {
            return;
        }
        _meter.CreateObservableUpDownCounter(
            name: "snaplitejob.jobs.queued",
            observeValue: getQueuedCount,
            unit: "{job}",
            description: "Current number of immediate jobs waiting in the queue."
        );
        _meter.CreateObservableUpDownCounter(
            name: "snaplitejob.jobs.delayed",
            observeValue: getDelayedCount,
            unit: "{job}",
            description: "Current number of delayed jobs awaiting dispatch."
        );

    }
    internal void RecordEnqueued(string jobName)
    {
        _enqueuedCounter.Add(1, new KeyValuePair<string, object?>("job.name", jobName));
    }
    internal void RecordWorkerStarted()
    {
        _activeWorkersCounter.Add(1);
    }
    internal void RecordWorkerStopped()
    {
        _activeWorkersCounter.Add(-1);
    }
    internal void RecordCompleted(string jobName, double durationMs)
    {
        var tag = new KeyValuePair<string, object?>("job.name", jobName);
        _completedCounter.Add(1, tag);
        _jobDurationHistogram.Record(durationMs, tag);
    }
    internal void RecordRetry(string jobName)
    {
        _retriedCounter.Add(1, new KeyValuePair<string, object?>("job.name", jobName));
    }
    internal void RecordFailed(string jobName, double durationMs)
    {
        var tag = new KeyValuePair<string, object?>("job.name", jobName);
        _failedCounter.Add(1, tag);
        _jobDurationHistogram.Record(durationMs, tag);
    }
    ///<inheritdoc/>
    public void Dispose()
    {
        if (_ownsMeter)
        {
            _meter.Dispose();
        }
    }

}
