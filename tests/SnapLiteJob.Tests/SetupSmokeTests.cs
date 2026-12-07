using Xunit;
namespace SnapLiteJob.Tests;

public sealed class SetupSmokeTests
{
    [Fact]
    public void Version_IsDefined()
    {
        Assert.Equal("1.0.0", SnapLiteJobMarker.Version);
    }
}
