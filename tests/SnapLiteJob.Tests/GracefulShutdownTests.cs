using Xunit;

namespace SnapLiteJob.Tests;

public sealed class GracefulShutdownTests
{
    [Fact]
    public async Task StopAsync_DrainsQueuedAndInFlightJobs_AndRejectsNewWork()
    {
        var firstStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var completed = 0;

        await using var host = SnapLiteJobTestHost.Create(o =>
        {
            o.MaxConcurrency = 1;
            o.ShutdownDrainTimeout = TimeSpan.FromSeconds(30);
        });
        await host.StartAsync();

        await host.Queue.EnqueueAsync(async (_, ct) =>
        {
            firstStarted.TrySetResult();
            await releaseFirst.Task.WaitAsync(ct);
            Interlocked.Increment(ref completed);
        });

        for (var i = 0; i < 4; i++)
        {
            await host.Queue.EnqueueAsync((_, _) =>
            {
                Interlocked.Increment(ref completed);
                return Task.CompletedTask;
            });
        }

        await firstStarted.Task;

        // Begin graceful shutdown while job #1 is in-flight and 4 are queued
        var stopTask = host.StopAsync();

        // New jobs must be rejected immediately once shutdown begins
        await SnapLiteJobTestHost.WaitUntilAsync(() => !host.Queue.TryEnqueue((_, _) => Task.CompletedTask, out _));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await host.Queue.EnqueueAsync((_, _) => Task.CompletedTask));
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await host.Queue.ScheduleAsync(TimeSpan.FromMinutes(1), (_, _) => Task.CompletedTask));

        // Release in-flight job -> remaining 4 queued jobs drain cleanly
        releaseFirst.TrySetResult();
        await stopTask.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(5, Volatile.Read(ref completed));
    }

    [Fact]
    public async Task StopAsync_WhenDrainTimeoutExpires_CancelsInFlightJobsCooperatively()
    {
        var jobStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var wasCancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var host = SnapLiteJobTestHost.Create(o =>
        {
            o.MaxConcurrency = 1;
            o.ShutdownDrainTimeout = TimeSpan.FromSeconds(10);
        });
        await host.StartAsync();

        await host.Queue.EnqueueAsync(async (_, ct) =>
        {
            jobStarted.TrySetResult();
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, host.Time, ct);
            }
            catch (OperationCanceledException)
            {
                wasCancelled.TrySetResult();
                throw;
            }
        });

        await jobStarted.Task;

        var stopTask = host.StopAsync();
        await host.AdvanceUntilAsync(TimeSpan.FromSeconds(5), () => stopTask.IsCompleted);

        await wasCancelled.Task.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.True(stopTask.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task StopAsync_WithZeroDrainTimeout_CancelsImmediately()
    {
        var jobStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelled = false;

        await using var host = SnapLiteJobTestHost.Create(o =>
        {
            o.MaxConcurrency = 1;
            o.ShutdownDrainTimeout = TimeSpan.Zero;
        });
        await host.StartAsync();

        await host.Queue.EnqueueAsync(async (_, ct) =>
        {
            jobStarted.TrySetResult();
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, host.Time, ct);
            }
            catch (OperationCanceledException)
            {
                cancelled = true;
                throw;
            }
        });

        await jobStarted.Task;
        await host.StopAsync();

        Assert.True(cancelled);
    }
}
