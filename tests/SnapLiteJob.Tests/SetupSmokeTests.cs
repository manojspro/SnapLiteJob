using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace SnapLiteJob.Tests;

public sealed class SetupSmokeTests
{
    [Fact]
    public void AddSnapLiteJob_RegistersQueue()
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSnapLiteJob();

        using var provider = services.BuildServiceProvider();
        var queue = provider.GetRequiredService<ISnapJobQueue>();

        Assert.NotNull(queue);
        Assert.Equal(0, queue.QueuedCount);
        Assert.Equal(0, queue.DelayedCount);
    }
}
