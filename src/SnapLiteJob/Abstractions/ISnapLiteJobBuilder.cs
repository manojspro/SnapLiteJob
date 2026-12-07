using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.DependencyInjection;
namespace SnapLiteJob;
/// <summary>
/// Fluent builder for registering typed jobs, recurring jobs, and dead-letter handlers with SnapLiteJob.
/// </summary>
public interface ISnapLiteJobBuilder
{
    /// <summary>
    /// Gets the underlying <see cref="IServiceCollection"/> being configured.
    /// </summary>
    IServiceCollection Services { get; }
    /// <summary>
    /// Registers a strongly typed background job handler for <typeparamref name="TPayload" />
    /// </summary>
    /// <param name="lifetime">The DI service lifetime. Defaults to <see cref="ServiceLifetime.Scoped"/>.</param>
    /// <typeparam name="TJob">The concrete job handler implementing <see cref="ISnapJob{TPayload}"/>.</typeparam>
    /// <typeparam name="TPayload">The payload type handled by <typeparamref name="TJob"/>.</typeparam>
    /// <returns>The same <see cref="ISnapLiteJobBuilder"/>instance for chaining</returns>
    ISnapLiteJobBuilder AddJob<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TJob,
        TPayload>(ServiceLifetime lifetime = ServiceLifetime.Scoped)
        where TJob : class, ISnapJob<TPayload>
        where TPayload : notnull;
    /// <summary>
    /// Registers a strongly typed recurring background job executed on a periodic interval without overlapping runs.
    /// </summary>
    /// <param name="name">A unique logical name for this recurring job.</param>
    /// <param name="interval">The positive time interval between consecutive runs.</param>
    /// <param name="configure">Optional callback to customize startup execution. retries, or timeout.</param>
    /// <param name="lifetime">The DI service lifetime. Defaul to <see cref="ServiceLifetime.Scoped"/>.</param>
    /// <typeparam name="TJob">The concrete job handler implementing <see cref="ISnapRecurringJob"/>.</typeparam>
    /// <returns>The same <see cref="ISnapLiteJobBuilder"/> instance for chaining.</returns>
    ISnapLiteJobBuilder AddRecurringJob<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TJob>(
        string name,
        TimeSpan interval,
        Action<SnapRecurringJobOptions>? configure = null,
        ServiceLifetime lifetime = ServiceLifetime.Scoped)
        where TJob : class, ISnapRecurringJob;
    /// <summary>
    /// Registers an inline delegate recurring background job executed on a periodic interval without overlapping runs.
    /// </summary>
    /// <param name="name">A unique logical name for this recurring job.</param>
    /// <param name="interval">The positive time interval between consecutive runs.</param>
    /// <param name="workItem">The asynchronous delegate invoked on each tick with a fresh scoped <see cref="IServiceProvider"/>.</param>
    /// <param name="configure">Optional callback to customize startup execution, retries, or timeout.</param>
    /// <returns>The same <see cref="ISnapLiteJobBuilder"/> instance for chaining.</returns>
    ISnapLiteJobBuilder AddRecurringJob(string name, TimeSpan interval, Func<IServiceProvider, CancellationToken, Task> workItem, Action<SnapRecurringJobOptions>? configure = null);
    /// <summary>
    /// Registers a dead-letter handler invoked in a fresh DI scope whenever a job exhausts all retries.
    /// </summary>
    /// <typeparam name="THandler">The concrete implementation of <see cref="ISnapDeadLetterHandler"/>.</typeparam>
    /// <param name="lifetime">The DI service lifetime, Defaults to <see cref="ServiceLifetime.Scoped"/>.</param>
    /// <returns>The same <see cref="ISnapLiteJobBuilder"/> instance for chaining </returns>
    ISnapLiteJobBuilder AddDeadLetterHandler<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] THandler>(
        ServiceLifetime lifetime = ServiceLifetime.Scoped)
        where THandler : class, ISnapDeadLetterHandler;
}
