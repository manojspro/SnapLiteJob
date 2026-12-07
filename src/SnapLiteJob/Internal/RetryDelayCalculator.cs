namespace SnapLiteJob;

internal static class RetryDelayCalculator
{
    /// <summary>
    /// Computes exponential backoff with optional equal jitter:
    /// cap = min(maxDelay, baseDelay * 2^(attempt - 1));
    /// with jitter: cap / 2 + sample * (cap / 2).
    /// </summary>
    public static TimeSpan Calculate(
        int attempt,
        TimeSpan baseDelay,
        TimeSpan maxDelay,
        bool useJitter,
        double? jitterSample = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(attempt, 1);

        var clampedMax = maxDelay < baseDelay ? baseDelay : maxDelay;

        // Avoid double overflow on high attempt counts.
        var exponent = Math.Min(attempt - 1, 30);
        var multiplier = Math.Pow(2, exponent);
        var rawMs = baseDelay.TotalMilliseconds * multiplier;
        var cappedMs = double.IsInfinity(rawMs) || rawMs > clampedMax.TotalMilliseconds
            ? clampedMax.TotalMilliseconds
            : rawMs;

        if (!useJitter)
        {
            return TimeSpan.FromMilliseconds(cappedMs);
        }

        var sample = jitterSample ?? Random.Shared.NextDouble();
        sample = Math.Clamp(sample, 0.0, 1.0);

        var half = cappedMs * 0.5;
        var jitteredMs = half + (sample * half);
        return TimeSpan.FromMilliseconds(jitteredMs);
    }
}
