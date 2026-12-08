using System.Threading.Channels;
using Xunit;

namespace SnapLiteJob.Tests;

public sealed class BackpressureAndConcurrencyTests
{
    [Fact]
    public async Task MaxConcurrency_LimitsSimultaneousWorkers()
    {
        var active = 0;
        var peakActive = 0;
        var completed = 0;
        var releaseGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var host = SnapLiteJobTestHost.Create(o => o.MaxConcurrency = 2);
        await host.StartAsync();

        for (var i = 0; i < 6; i++)
        {
            await host.Queue.EnqueueAsync(async (_, ct) =>
            {
                var current = Interlocked.Increment(ref active);
                UpdatePeak(ref peakActive, current);

                await releaseGate.Task.WaitAsync(ct);

                Interlocked.Decrement(ref active);
                Interlocked.Increment(ref completed);
            });
        }

        await SnapLiteJobTestHost.WaitUntilAsync(() => Volatile.Read(ref active) == 2);
        await Task.Delay(30);
        Assert.Equal(2, Volatile.Read(ref peakActive));

        releaseGate.TrySetResult();
        await SnapLiteJobTestHost.WaitUntilAsync(() => Volatile.Read(ref completed) == 6);
        Assert.Equal(2, Volatile.Read(ref peakActive));
    }

    [Fact]
    public async Task BoundedQueue_AppliesBackpressureAndRejectsTryEnqueueWhenFull()
    {
        var workerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var workerGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var host = SnapLiteJobTestHost.Create(o =>
        {
            o.MaxConcurrency = 1;
            o.QueueCapacity = 2;
            o.FullMode = BoundedChannelFullMode.Wait;
        });
        await host.StartAsync();

        // Occupy the single worker
        await host.Queue.EnqueueAsync(async (_, ct) =>
        {
            workerStarted.TrySetResult();
            await workerGate.Task.WaitAsync(ct);
        });
        await workerStarted.Task;

        // Fill capacity = 2
        Assert.True(host.Queue.TryEnqueue((_, _) => Task.CompletedTask, out _));
        Assert.True(host.Queue.TryEnqueue((_, _) => Task.CompletedTask, out _));
        Assert.Equal(2, host.Queue.QueuedCount);

        // Queue is full -> TryEnqueue returns false immediately
        Assert.False(host.Queue.TryEnqueue((_, _) => Task.CompletedTask, out var rejectedId));
        Assert.Equal(default, rejectedId);

        // EnqueueAsync waits on backpressure and respects caller cancellation
        using var cancelCts = new CancellationTokenSource(TimeSpan.FromMilliseconds(50));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await host.Queue.EnqueueAsync((_, _) => Task.CompletedTask, cancellationToken: cancelCts.Token));

        workerGate.TrySetResult();
        await host.StopAsync();
    }

    [Fact]
    public async Task HighVolumeConcurrencyStress_ExecutesAllJobsExactlyOnce()
    {
        const int totalJobs = 500;
        var executed = 0;

        await using var host = SnapLiteJobTestHost.Create(o =>
        {
            o.MaxConcurrency = 4;
            o.QueueCapacity = 64;
        });
        await host.StartAsync();

        var producerTasks = Enumerable.Range(0, 5).Select(_ => Task.Run(async () =>
        {
            for (var i = 0; i < totalJobs / 5; i++)
            {
                await host.Queue.EnqueueAsync((_, _) =>
                {
                    Interlocked.Increment(ref executed);
                    return Task.CompletedTask;
                });
            }
        }));

        await Task.WhenAll(producerTasks);
        await host.StopAsync();

        Assert.Equal(totalJobs, Volatile.Read(ref executed));
    }

    private static void UpdatePeak(ref int peak, int candidate)
    {
        int current;
        do
        {
            current = Volatile.Read(ref peak);
            if (candidate <= current)
            {
                return;
            }
        }
        while (Interlocked.CompareExchange(ref peak, candidate, current) != current);
    }
}
