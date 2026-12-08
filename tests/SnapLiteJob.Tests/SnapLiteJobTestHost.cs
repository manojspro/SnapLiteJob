using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;

namespace SnapLiteJob.Tests;

internal sealed class SnapLiteJobTestHost : IAsyncDisposable
{
    private readonly ServiceProvider _provider;
    private readonly IHostedService _hostedService;
    private bool _started;
    private bool _stopped;

    private SnapLiteJobTestHost(ServiceProvider provider, FakeTimeProvider timeProvider)
    {
        _provider = provider;
        Time = timeProvider;
        Queue = provider.GetRequiredService<ISnapJobQueue>();
        _hostedService = provider.GetServices<IHostedService>().Single();
    }

    public FakeTimeProvider Time { get; }

    public ISnapJobQueue Queue { get; }

    public IServiceProvider Services => _provider;

    public static SnapLiteJobTestHost Create(
        Action<SnapLiteJobOptions>? configureOptions = null,
        Action<ISnapLiteJobBuilder>? configureBuilder = null,
        Action<IServiceCollection>? configureServices = null)
    {
        var timeProvider = new FakeTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<TimeProvider>(timeProvider);

        configureServices?.Invoke(services);

        var builder = services.AddSnapLiteJob(options =>
        {
            options.UseRetryJitter = false;
            configureOptions?.Invoke(options);
        });

        configureBuilder?.Invoke(builder);

        var provider = services.BuildServiceProvider();
        return new SnapLiteJobTestHost(provider, timeProvider);
    }

    public async Task StartAsync(CancellationToken cancellationToken = default)
    {
        await _hostedService.StartAsync(cancellationToken);
        _started = true;
    }

    public async Task StopAsync(CancellationToken cancellationToken = default)
    {
        if (_stopped)
        {
            return;
        }

        _stopped = true;
        await _hostedService.StopAsync(cancellationToken);
    }

    public static async Task WaitUntilAsync(Func<bool> condition, int timeoutMs = 5_000)
    {
        var deadline = Environment.TickCount64 + timeoutMs;
        while (!condition())
        {
            if (Environment.TickCount64 > deadline)
            {
                throw new TimeoutException($"Condition was not satisfied within {timeoutMs} ms.");
            }

            await Task.Delay(5);
        }
    }

    public async Task AdvanceUntilAsync(TimeSpan step, Func<bool> condition, int maxSteps = 200)
    {
        for (var i = 0; i < maxSteps; i++)
        {
            if (condition())
            {
                return;
            }

            Time.Advance(step);
            await Task.Delay(5);
        }

        if (!condition())
        {
            throw new TimeoutException($"Condition was not satisfied after {maxSteps} advances of {step}.");
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_started && !_stopped)
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await StopAsync(cts.Token);
        }

        await _provider.DisposeAsync();
    }
}
