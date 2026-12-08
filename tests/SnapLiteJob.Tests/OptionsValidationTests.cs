using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Xunit;

namespace SnapLiteJob.Tests;

public sealed class OptionsValidationTests
{
    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void InvalidMaxConcurrency_ThrowsOptionsValidationException(int value)
    {
        AssertInvalidOptions(o => o.MaxConcurrency = value);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-5)]
    public void InvalidQueueCapacity_ThrowsOptionsValidationException(int value)
    {
        AssertInvalidOptions(o => o.QueueCapacity = value);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void InvalidMaxDelayedJobs_ThrowsOptionsValidationException(int value)
    {
        AssertInvalidOptions(o => o.MaxDelayedJobs = value);
    }

    [Fact]
    public void InvalidFullMode_ThrowsOptionsValidationException()
    {
        AssertInvalidOptions(o => o.FullMode = (BoundedChannelFullMode)999);
    }

    [Fact]
    public void NegativeDefaultMaxRetries_ThrowsOptionsValidationException()
    {
        AssertInvalidOptions(o => o.DefaultMaxRetries = -1);
    }

    [Fact]
    public void NonPositiveBaseDelay_ThrowsOptionsValidationException()
    {
        AssertInvalidOptions(o => o.DefaultRetryBaseDelay = TimeSpan.Zero);
    }

    [Fact]
    public void MaxRetryDelayLessThanBaseDelay_ThrowsOptionsValidationException()
    {
        AssertInvalidOptions(o =>
        {
            o.DefaultRetryBaseDelay = TimeSpan.FromSeconds(10);
            o.DefaultMaxRetryDelay = TimeSpan.FromSeconds(5);
        });
    }

    [Fact]
    public void NonPositiveDefaultJobTimeout_ThrowsOptionsValidationException()
    {
        AssertInvalidOptions(o => o.DefaultJobTimeout = TimeSpan.Zero);
    }

    [Fact]
    public void NegativeShutdownDrainTimeout_ThrowsOptionsValidationException()
    {
        AssertInvalidOptions(o => o.ShutdownDrainTimeout = TimeSpan.FromMilliseconds(-1));
    }

    [Fact]
    public void PerJobOptions_InvalidValues_ThrowArgumentOutOfRange()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new SnapJobOptions { MaxRetries = -1 }.Validate());
        Assert.Throws<ArgumentOutOfRangeException>(() => new SnapJobOptions { RetryBaseDelay = TimeSpan.Zero }.Validate());
        Assert.Throws<ArgumentOutOfRangeException>(() => new SnapJobOptions { MaxRetryDelay = TimeSpan.Zero }.Validate());
        Assert.Throws<ArgumentOutOfRangeException>(() => new SnapJobOptions
        {
            RetryBaseDelay = TimeSpan.FromSeconds(5),
            MaxRetryDelay = TimeSpan.FromSeconds(1),
        }.Validate());
        Assert.Throws<ArgumentOutOfRangeException>(() => new SnapJobOptions { Timeout = TimeSpan.Zero }.Validate());
    }

    [Fact]
    public async Task DuplicateRecurringJobName_ThrowsOnStart()
    {
        await using var host = SnapLiteJobTestHost.Create(
            configureBuilder: b => b
                .AddRecurringJob("sync-orders", TimeSpan.FromMinutes(1), (_, _) => Task.CompletedTask)
                .AddRecurringJob("SYNC-ORDERS", TimeSpan.FromMinutes(2), (_, _) => Task.CompletedTask));

        await Assert.ThrowsAsync<InvalidOperationException>(() => host.StartAsync());
    }

    [Fact]
    public void BuilderGuards_ValidateArguments()
    {
        var services = new ServiceCollection();
        var builder = services.AddSnapLiteJob();

        Assert.Throws<ArgumentException>(() => builder.AddRecurringJob("   ", TimeSpan.FromSeconds(1), (_, _) => Task.CompletedTask));
        Assert.Throws<ArgumentOutOfRangeException>(() => builder.AddRecurringJob("job", TimeSpan.Zero, (_, _) => Task.CompletedTask));
        Assert.Throws<ArgumentNullException>(() => builder.AddRecurringJob("job", TimeSpan.FromSeconds(1), null!));
    }

    [Fact]
    public void SnapJobId_NewId_IsUniqueAndFormatsCleanly()
    {
        var first = SnapJobId.NewId();
        var second = SnapJobId.NewId();

        Assert.NotEqual(first, second);
        Assert.False(string.IsNullOrWhiteSpace(first.ToString()));
        Assert.Equal(string.Empty, default(SnapJobId).ToString());
    }

    private static void AssertInvalidOptions(Action<SnapLiteJobOptions> configure)
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSnapLiteJob(configure);

        using var provider = services.BuildServiceProvider();
        Assert.Throws<OptionsValidationException>(() => provider.GetRequiredService<IOptions<SnapLiteJobOptions>>().Value);
    }
}
