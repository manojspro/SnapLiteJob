using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace SnapLiteJob.Tests;

public sealed class RetryTimeoutAndDeadLetterTests
{
    [Fact]
    public async Task Retries_WithExponentialBackoff_EventuallySucceed()
    {
        var attempts = 0;
        var attemptTimestamps = new ConcurrentQueue<DateTimeOffset>();
        var succeeded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var host = SnapLiteJobTestHost.Create(o =>
        {
            o.DefaultMaxRetries = 3;
            o.DefaultRetryBaseDelay = TimeSpan.FromSeconds(2);
            o.DefaultMaxRetryDelay = TimeSpan.FromSeconds(30);
        });
        await host.StartAsync();

        await host.Queue.EnqueueAsync((_, _) =>
        {
            attemptTimestamps.Enqueue(host.Time.GetUtcNow());
            if (Interlocked.Increment(ref attempts) < 3)
            {
                throw new InvalidOperationException("Temporary failure");
            }

            succeeded.TrySetResult();
            return Task.CompletedTask;
        });

        // Attempt 1 runs at t=0 -> backoff 2s; Attempt 2 at t=2s -> backoff 4s; Attempt 3 at t=6s
        await SnapLiteJobTestHost.WaitUntilAsync(() => Volatile.Read(ref attempts) == 1);
        await host.AdvanceUntilAsync(TimeSpan.FromSeconds(1), () => succeeded.Task.IsCompleted);

        Assert.Equal(3, Volatile.Read(ref attempts));
        var times = attemptTimestamps.ToArray();
        Assert.Equal(3, times.Length);
        Assert.True(times[1] - times[0] >= TimeSpan.FromSeconds(2));
        Assert.True(times[2] - times[1] >= TimeSpan.FromSeconds(4));
    }

    [Fact]
    public async Task PerJobTimeout_ConvertsToTimeoutExceptionAndRetries()
    {
        var attempts = 0;
        var firstStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondCompleted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var host = SnapLiteJobTestHost.Create(o =>
        {
            o.DefaultMaxRetries = 1;
            o.DefaultRetryBaseDelay = TimeSpan.FromSeconds(1);
        });
        await host.StartAsync();

        await host.Queue.EnqueueAsync(
            async (_, ct) =>
            {
                var attempt = Interlocked.Increment(ref attempts);
                if (attempt == 1)
                {
                    firstStarted.TrySetResult();
                    await Task.Delay(Timeout.InfiniteTimeSpan, host.Time, ct);
                }

                secondCompleted.TrySetResult();
            },
            new SnapJobOptions
            {
                JobName = "slow-webhook",
                Timeout = TimeSpan.FromSeconds(5),
            });

        await firstStarted.Task;
        // Timeout fires at +5s, retry fires at +6s
        await host.AdvanceUntilAsync(TimeSpan.FromSeconds(1), () => secondCompleted.Task.IsCompleted);

        Assert.Equal(2, Volatile.Read(ref attempts));
    }

    [Fact]
    public async Task PermanentFailure_InvokesBothDiAndInlineDeadLetterHandlersInIsolation()
    {
        var diContexts = new ConcurrentBag<SnapDeadLetterContext>();
        var inlineContexts = new ConcurrentBag<SnapDeadLetterContext>();
        var nextJobRan = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var host = SnapLiteJobTestHost.Create(
            configureOptions: o =>
            {
                o.DefaultMaxRetries = 1;
                o.DefaultRetryBaseDelay = TimeSpan.FromSeconds(1);
                o.OnDeadLetterAsync = (ctx, _) =>
                {
                    inlineContexts.Add(ctx);
                    throw new InvalidOperationException("Inline DLQ bug should not crash worker");
                };
            },
            configureBuilder: b => b
                .AddDeadLetterHandler<FaultyDeadLetterHandler>()
                .AddDeadLetterHandler<RecordingDeadLetterHandler>(),
            configureServices: s => s.AddSingleton(diContexts));

        await host.StartAsync();

        var jobId = await host.Queue.EnqueueAsync(
            (_, _) => throw new IOException("Permanent boom"),
            new SnapJobOptions { JobName = "failing-job" });

        await host.AdvanceUntilAsync(TimeSpan.FromSeconds(1), () => !diContexts.IsEmpty && !inlineContexts.IsEmpty);

        // Verify worker stayed healthy after dead-letter handler exceptions
        await host.Queue.EnqueueAsync((_, _) =>
        {
            nextJobRan.TrySetResult();
            return Task.CompletedTask;
        });

        await nextJobRan.Task.WaitAsync(TimeSpan.FromSeconds(3));

        var dlq = Assert.Single(diContexts);
        var inline = Assert.Single(inlineContexts);
        Assert.Equal(jobId, dlq.JobId);
        Assert.Equal("failing-job", dlq.JobName);
        Assert.Equal(2, dlq.AttemptsMade);
        Assert.IsType<IOException>(dlq.Exception);
        Assert.Equal(dlq.JobId, inline.JobId);
    }

    private sealed class FaultyDeadLetterHandler : ISnapDeadLetterHandler
    {
        public Task HandleAsync(SnapDeadLetterContext context, CancellationToken cancellationToken)
        {
            throw new InvalidOperationException("Broken handler should be isolated");
        }
    }

    private sealed class RecordingDeadLetterHandler : ISnapDeadLetterHandler
    {
        private readonly ConcurrentBag<SnapDeadLetterContext> _contexts;

        public RecordingDeadLetterHandler(ConcurrentBag<SnapDeadLetterContext> contexts)
        {
            _contexts = contexts;
        }

        public Task HandleAsync(SnapDeadLetterContext context, CancellationToken cancellationToken)
        {
            _contexts.Add(context);
            return Task.CompletedTask;
        }
    }
}
