using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace SnapLiteJob.Tests;

public sealed class ObservabilityMetricsTests
{
    [Fact]
    public async Task Diagnostics_EmitsAllExpectedOpenTelemetryInstruments()
    {
        using var meterFactory = new IsolatedMeterFactory();
        var counts = new ConcurrentDictionary<string, long>();
        var durations = new ConcurrentBag<double>();
        var gaugeReadings = new ConcurrentDictionary<string, int>();

        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (meterFactory.Owns(instrument.Meter))
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((inst, value, _, _) =>
            counts.AddOrUpdate(inst.Name, value, (_, prev) => prev + value));
        listener.SetMeasurementEventCallback<int>((inst, value, _, _) =>
            gaugeReadings[inst.Name] = value);
        listener.SetMeasurementEventCallback<double>((inst, value, _, _) =>
        {
            if (inst.Name == "snaplitejob.job.duration")
            {
                durations.Add(value);
            }
        });
        listener.Start();

        var failDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var host = SnapLiteJobTestHost.Create(
            configureOptions: o =>
            {
                o.DefaultMaxRetries = 1;
                o.DefaultRetryBaseDelay = TimeSpan.FromSeconds(1);
                o.OnDeadLetterAsync = (_, _) =>
                {
                    failDone.TrySetResult();
                    return Task.CompletedTask;
                };
            },
            configureServices: s => s.AddSingleton<IMeterFactory>(meterFactory));

        await host.StartAsync();

        // 1. Successful job
        await host.Queue.EnqueueAsync((_, _) => Task.CompletedTask, new SnapJobOptions { JobName = "ok-job" });

        // 2. Permanently failing job (1 retry -> 1 dead-letter)
        await host.Queue.EnqueueAsync((_, _) => throw new InvalidOperationException("fail"), new SnapJobOptions { JobName = "bad-job" });

        // 3. Delayed job to observe delayed gauge
        await host.Queue.ScheduleAsync(TimeSpan.FromHours(1), (_, _) => Task.CompletedTask, new SnapJobOptions { JobName = "later-job" });

        await host.AdvanceUntilAsync(TimeSpan.FromSeconds(1), () => failDone.Task.IsCompleted);
        listener.RecordObservableInstruments();
        await host.StopAsync();

        Assert.Equal(3, counts["snaplitejob.jobs.enqueued"]);
        Assert.Equal(1, counts["snaplitejob.jobs.completed"]);
        Assert.Equal(1, counts["snaplitejob.jobs.retried"]);
        Assert.Equal(1, counts["snaplitejob.jobs.failed"]);
        Assert.Equal(2, durations.Count);
        Assert.True(gaugeReadings.ContainsKey("snaplitejob.jobs.queued"));
        Assert.Equal(1, gaugeReadings["snaplitejob.jobs.delayed"]);
    }

    private sealed class IsolatedMeterFactory : IMeterFactory
    {
        private readonly List<Meter> _meters = [];

        public Meter Create(MeterOptions options)
        {
            var meter = new Meter(options);
            _meters.Add(meter);
            return meter;
        }

        public bool Owns(Meter meter)
        {
            return _meters.Contains(meter);
        }

        public void Dispose()
        {
            foreach (var meter in _meters)
            {
                meter.Dispose();
            }
        }
    }
}
