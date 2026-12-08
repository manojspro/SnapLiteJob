using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace SnapLiteJob.Tests;

public sealed class DelayedAndRecurringJobTests
{
    [Fact]
    public async Task ScheduleAsync_OutOfOrderDelays_DispatchesEarliestFirst()
    {
        var executionOrder = new ConcurrentQueue<string>();

        await using var host = SnapLiteJobTestHost.Create(o => o.MaxConcurrency = 1);
        await host.StartAsync();

        await host.Queue.ScheduleAsync(
            TimeSpan.FromMinutes(10),
            (_, _) =>
            {
                executionOrder.Enqueue("late");
                return Task.CompletedTask;
            });

        await host.Queue.ScheduleAsync(
            TimeSpan.FromMinutes(1),
            (_, _) =>
            {
                executionOrder.Enqueue("early");
                return Task.CompletedTask;
            });

        Assert.Equal(2, host.Queue.DelayedCount);

        await host.AdvanceUntilAsync(TimeSpan.FromSeconds(30), () => executionOrder.Count == 1);
        Assert.Equal(["early"], executionOrder.ToArray());

        await host.AdvanceUntilAsync(TimeSpan.FromMinutes(2), () => executionOrder.Count == 2);
        Assert.Equal(["early", "late"], executionOrder.ToArray());
        Assert.Equal(0, host.Queue.DelayedCount);
    }

    [Fact]
    public async Task ScheduleAsync_DateTimeOffsetAndTypedPayload_WorksAndImmediateWhenPast()
    {
        var results = new ConcurrentBag<string>();

        await using var host = SnapLiteJobTestHost.Create(
            configureBuilder: b => b.AddJob<AuditJob, AuditPayload>(),
            configureServices: s => s.AddSingleton(results));
        await host.StartAsync();

        // Past timestamp runs immediately without entering delayed queue
        await host.Queue.ScheduleAsync(host.Time.GetUtcNow().AddMinutes(-1), new AuditPayload("past"));
        await SnapLiteJobTestHost.WaitUntilAsync(() => results.Contains("past"));

        // Future timestamp runs on schedule
        await host.Queue.ScheduleAsync(host.Time.GetUtcNow().AddMinutes(5), new AuditPayload("future"));
        Assert.Equal(1, host.Queue.DelayedCount);

        await host.AdvanceUntilAsync(TimeSpan.FromMinutes(1), () => results.Contains("future"));
        Assert.Contains("future", results);
    }

    [Fact]
    public async Task ScheduleAsync_ExceedingMaxDelayedJobs_Throws()
    {
        await using var host = SnapLiteJobTestHost.Create(o => o.MaxDelayedJobs = 1);
        await host.StartAsync();

        await host.Queue.ScheduleAsync(TimeSpan.FromHours(1), (_, _) => Task.CompletedTask);

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await host.Queue.ScheduleAsync(TimeSpan.FromHours(2), (_, _) => Task.CompletedTask));
    }

    [Fact]
    public async Task RecurringJob_PreventsOverlappingRuns_AndSupportsRunOnStartup()
    {
        var active = 0;
        var peakActive = 0;
        var runs = 0;
        var firstRunStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirstRun = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var host = SnapLiteJobTestHost.Create(
            configureBuilder: b => b.AddRecurringJob(
                "slow-sync",
                TimeSpan.FromSeconds(5),
                async (_, ct) =>
                {
                    var current = Interlocked.Increment(ref active);
                    if (current > Volatile.Read(ref peakActive))
                    {
                        Interlocked.Exchange(ref peakActive, current);
                    }

                    var runNumber = Interlocked.Increment(ref runs);
                    if (runNumber == 1)
                    {
                        firstRunStarted.TrySetResult();
                        await releaseFirstRun.Task.WaitAsync(ct);
                    }

                    Interlocked.Decrement(ref active);
                },
                r => r.RunOnStartup = true));

        await host.StartAsync();
        await firstRunStarted.Task.WaitAsync(TimeSpan.FromSeconds(3));

        // Advance past multiple intervals while run #1 is still blocked
        host.Time.Advance(TimeSpan.FromSeconds(5));
        await Task.Delay(20);
        host.Time.Advance(TimeSpan.FromSeconds(5));
        await Task.Delay(20);

        Assert.Equal(1, Volatile.Read(ref runs));
        Assert.Equal(1, Volatile.Read(ref peakActive));

        // Release run #1 -> next tick runs cleanly without overlap
        releaseFirstRun.TrySetResult();
        await host.AdvanceUntilAsync(TimeSpan.FromSeconds(5), () => Volatile.Read(ref runs) >= 2);
        Assert.Equal(1, Volatile.Read(ref peakActive));
    }

    [Fact]
    public async Task TypedRecurringJob_ExecutesOnInterval()
    {
        var counter = new RunCounter();

        await using var host = SnapLiteJobTestHost.Create(
            configureBuilder: b => b.AddRecurringJob<HeartbeatJob>("heartbeat", TimeSpan.FromSeconds(10), r => r.RunOnStartup = true),
            configureServices: s => s.AddSingleton(counter));

        await host.StartAsync();
        await SnapLiteJobTestHost.WaitUntilAsync(() => counter.Count >= 1);

        await host.AdvanceUntilAsync(TimeSpan.FromSeconds(10), () => counter.Count >= 2);
        Assert.True(counter.Count >= 2);
    }

    private sealed record AuditPayload(string EventName);

    private sealed class AuditJob : ISnapJob<AuditPayload>
    {
        private readonly ConcurrentBag<string> _results;

        public AuditJob(ConcurrentBag<string> results)
        {
            _results = results;
        }

        public Task ExecuteAsync(AuditPayload payload, CancellationToken cancellationToken)
        {
            _results.Add(payload.EventName);
            return Task.CompletedTask;
        }
    }

    private sealed class RunCounter
    {
        private int _count;

        public int Count => Volatile.Read(ref _count);

        public void Increment()
        {
            Interlocked.Increment(ref _count);
        }
    }

    private sealed class HeartbeatJob : ISnapRecurringJob
    {
        private readonly RunCounter _counter;

        public HeartbeatJob(RunCounter counter)
        {
            _counter = counter;
        }

        public Task ExecuteAsync(CancellationToken cancellationToken)
        {
            _counter.Increment();
            return Task.CompletedTask;
        }
    }
}
