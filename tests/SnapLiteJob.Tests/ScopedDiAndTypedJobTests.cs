using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace SnapLiteJob.Tests;

public sealed class ScopedDiAndTypedJobTests
{
    [Fact]
    public async Task InlineJobs_EachReceiveFreshDisposedServiceScope()
    {
        var observedIds = new ConcurrentBag<Guid>();
        var disposedIds = new ConcurrentBag<Guid>();
        var doneCount = 0;

        await using var host = SnapLiteJobTestHost.Create(
            configureOptions: o => o.MaxConcurrency = 2,
            configureServices: s => s.AddScoped(_ => new ScopedResource(disposedIds)));

        await host.StartAsync();

        for (var i = 0; i < 6; i++)
        {
            await host.Queue.EnqueueAsync((sp, _) =>
            {
                var resource = sp.GetRequiredService<ScopedResource>();
                observedIds.Add(resource.Id);
                Interlocked.Increment(ref doneCount);
                return Task.CompletedTask;
            });
        }

        await SnapLiteJobTestHost.WaitUntilAsync(() => Volatile.Read(ref doneCount) == 6);
        await host.StopAsync();

        Assert.Equal(6, observedIds.Distinct().Count());
        Assert.Equal(observedIds.Order(), disposedIds.Order());
    }

    [Fact]
    public async Task RetriedJob_CreatesFreshScopePerAttempt_DisposingFailedScope()
    {
        var attemptScopes = new ConcurrentQueue<Guid>();
        var disposedScopes = new ConcurrentBag<Guid>();
        var attempts = 0;
        var completed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var host = SnapLiteJobTestHost.Create(
            configureOptions: o =>
            {
                o.DefaultMaxRetries = 2;
                o.DefaultRetryBaseDelay = TimeSpan.FromSeconds(1);
            },
            configureServices: s => s.AddScoped(_ => new ScopedResource(disposedScopes)));

        await host.StartAsync();

        await host.Queue.EnqueueAsync((sp, _) =>
        {
            var resource = sp.GetRequiredService<ScopedResource>();
            attemptScopes.Enqueue(resource.Id);

            if (Interlocked.Increment(ref attempts) == 1)
            {
                throw new InvalidOperationException("Transient DB error");
            }

            completed.TrySetResult();
            return Task.CompletedTask;
        });

        await host.AdvanceUntilAsync(TimeSpan.FromSeconds(1), () => completed.Task.IsCompleted);
        await host.StopAsync();

        var ids = attemptScopes.ToArray();
        Assert.Equal(2, ids.Length);
        Assert.NotEqual(ids[0], ids[1]);
        Assert.Contains(ids[0], disposedScopes);
        Assert.Contains(ids[1], disposedScopes);
    }

    [Fact]
    public async Task TypedJob_ExecutesViaEnqueueAndTryEnqueue()
    {
        var received = new ConcurrentBag<string>();

        await using var host = SnapLiteJobTestHost.Create(
            configureBuilder: b => b.AddJob<EmailJobHandler, EmailPayload>(),
            configureServices: s => s.AddSingleton(received));

        await host.StartAsync();

        var id1 = await host.Queue.EnqueueAsync(new EmailPayload("first@example.com"));
        var accepted = host.Queue.TryEnqueue(new EmailPayload("second@example.com"), out var id2);

        Assert.True(accepted);
        Assert.NotEqual(id1, id2);

        await SnapLiteJobTestHost.WaitUntilAsync(() => received.Count == 2);
        Assert.Contains("first@example.com", received);
        Assert.Contains("second@example.com", received);
    }

    private sealed class ScopedResource : IDisposable
    {
        private readonly ConcurrentBag<Guid> _disposedBag;

        public ScopedResource(ConcurrentBag<Guid> disposedBag)
        {
            _disposedBag = disposedBag;
        }

        public Guid Id { get; } = Guid.NewGuid();

        public void Dispose()
        {
            _disposedBag.Add(Id);
        }
    }

    private sealed record EmailPayload(string Recipient);

    private sealed class EmailJobHandler : ISnapJob<EmailPayload>
    {
        private readonly ConcurrentBag<string> _received;

        public EmailJobHandler(ConcurrentBag<string> received)
        {
            _received = received;
        }

        public Task ExecuteAsync(EmailPayload payload, CancellationToken cancellationToken)
        {
            _received.Add(payload.Recipient);
            return Task.CompletedTask;
        }
    }
}
