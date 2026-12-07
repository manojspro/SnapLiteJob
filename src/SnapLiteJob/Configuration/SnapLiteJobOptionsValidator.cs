using System.Threading.Channels;
using Microsoft.Extensions.Options;

namespace SnapLiteJob;

internal sealed class SnapLiteJobOptionsValidator : IValidateOptions<SnapLiteJobOptions>
{
    public ValidateOptionsResult Validate(string? name, SnapLiteJobOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        List<string>? failures = null;

        if (options.MaxConcurrency < 1)
        {
            AddFailure(ref failures, $"{nameof(options.MaxConcurrency)} must be at least 1.");
        }

        if (options.QueueCapacity < 1)
        {
            AddFailure(ref failures, $"{nameof(options.QueueCapacity)} must be at least 1.");
        }

        if (options.MaxDelayedJobs < 1)
        {
            AddFailure(ref failures, $"{nameof(options.MaxDelayedJobs)} must be at least 1.");
        }

        if (!Enum.IsDefined(options.FullMode))
        {
            AddFailure(ref failures, $"{nameof(options.FullMode)} has an invalid BoundedChannelFullMode value.");
        }

        if (options.DefaultMaxRetries < 0)
        {
            AddFailure(ref failures, $"{nameof(options.DefaultMaxRetries)} cannot be negative.");
        }

        if (options.DefaultRetryBaseDelay <= TimeSpan.Zero)
        {
            AddFailure(ref failures, $"{nameof(options.DefaultRetryBaseDelay)} must be greater than TimeSpan.Zero.");
        }

        if (options.DefaultMaxRetryDelay < options.DefaultRetryBaseDelay)
        {
            AddFailure(ref failures, $"{nameof(options.DefaultMaxRetryDelay)} must be greater than or equal to {nameof(options.DefaultRetryBaseDelay)}.");
        }

        if (options.DefaultJobTimeout.HasValue && options.DefaultJobTimeout.Value <= TimeSpan.Zero)
        {
            AddFailure(ref failures, $"{nameof(options.DefaultJobTimeout)} must be greater than TimeSpan.Zero when specified.");
        }

        if (options.ShutdownDrainTimeout < TimeSpan.Zero)
        {
            AddFailure(ref failures, $"{nameof(options.ShutdownDrainTimeout)} cannot be negative.");
        }

        return failures is null
            ? ValidateOptionsResult.Success
            : ValidateOptionsResult.Fail(failures);
    }

    private static void AddFailure(ref List<string>? failures, string message)
    {
        failures ??= [];
        failures.Add(message);
    }
}
