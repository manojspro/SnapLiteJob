namespace SnapLiteJob;

/// <summary>
/// Represents a unique, lightweight identifier for a background job.
/// </summary>
/// <param name="Value">The string representation of the job identifier.</param>
public readonly record struct SnapJobId(string Value)
{
    /// <summary>
    /// Creates a new globally unique <see cref="SnapJobId"/>.
    /// </summary>
    /// <returns>A newly generated <see cref="SnapJobId"/>.</returns>
    public static SnapJobId NewId()
    {
        return new SnapJobId(Guid.NewGuid().ToString("N"));
    }

    /// <summary>
    /// Returns the string representation of this job identifier.
    /// </summary>
    /// <returns>The underlying identifier value.</returns>
    public override string ToString()
    {
        return Value ?? string.Empty;
    }
};
