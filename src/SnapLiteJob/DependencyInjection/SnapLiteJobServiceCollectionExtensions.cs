using System.Diagnostics.CodeAnalysis;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace SnapLiteJob;

/// <summary>
/// Extension methods for registering SnapLiteJob services into an <see cref="IServiceCollection"/>.
/// </summary>
public static class SnapLiteJobServiceCollectionExtensions
{
    /// <summary>
    /// Adds SnapLiteJob background processing services to the specified <see cref="IServiceCollection"/>.
    /// </summary>
    /// <param name="services">The dependency injection service collection.</param>
    /// <param name="configure">Optional callback to configure <see cref="SnapLiteJobOptions"/>.</param>
    /// <returns>An <see cref="ISnapLiteJobBuilder"/> for registering typed jobs, recurring jobs, and dead-letter handlers.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="services"/> is <see langword="null"/>.</exception>
    public static ISnapLiteJobBuilder AddSnapLiteJob(
        this IServiceCollection services,
        Action<SnapLiteJobOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        var optionsBuilder = services.AddOptions<SnapLiteJobOptions>();
        if (configure is not null)
        {
            optionsBuilder.Configure(configure);
        }

        services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IValidateOptions<SnapLiteJobOptions>, SnapLiteJobOptionsValidator>());

        services.TryAddSingleton(static sp => new SnapLiteJobDiagnostics(sp.GetService<IMeterFactory>()));

        services.TryAddSingleton(static sp => new SnapJobQueue(
            sp.GetRequiredService<IOptions<SnapLiteJobOptions>>(),
            sp.GetRequiredService<SnapLiteJobDiagnostics>(),
            sp.GetRequiredService<ILogger<SnapJobQueue>>(),
            sp.GetService<TimeProvider>()));

        services.TryAddSingleton<ISnapJobQueue>(static sp => sp.GetRequiredService<SnapJobQueue>());

        services.TryAddSingleton(static sp => new SnapJobExecutor(
            sp.GetRequiredService<IServiceScopeFactory>(),
            sp.GetRequiredService<IOptions<SnapLiteJobOptions>>(),
            sp.GetRequiredService<SnapLiteJobDiagnostics>(),
            sp.GetRequiredService<ILogger<SnapJobExecutor>>(),
            sp.GetService<TimeProvider>()));

        services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IHostedService, SnapLiteJobHostedService>(static sp => new SnapLiteJobHostedService(
                sp.GetRequiredService<SnapJobQueue>(),
                sp.GetRequiredService<SnapJobExecutor>(),
                sp.GetRequiredService<IOptions<SnapLiteJobOptions>>(),
                sp.GetServices<RecurringJobRegistration>(),
                sp.GetRequiredService<ILogger<SnapLiteJobHostedService>>(),
                sp.GetService<TimeProvider>())));

        return new SnapLiteJobBuilder(services);
    }

    private sealed class SnapLiteJobBuilder : ISnapLiteJobBuilder
    {
        public SnapLiteJobBuilder(IServiceCollection services)
        {
            Services = services;
        }

        public IServiceCollection Services { get; }

        public ISnapLiteJobBuilder AddJob<
            [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TJob,
            TPayload>(ServiceLifetime lifetime = ServiceLifetime.Scoped)
            where TJob : class, ISnapJob<TPayload>
            where TPayload : notnull
        {
            Services.TryAdd(new ServiceDescriptor(typeof(ISnapJob<TPayload>), typeof(TJob), lifetime));
            return this;
        }

        public ISnapLiteJobBuilder AddRecurringJob<
            [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TJob>(
            string name,
            TimeSpan interval,
            Action<SnapRecurringJobOptions>? configure = null,
            ServiceLifetime lifetime = ServiceLifetime.Scoped)
            where TJob : class, ISnapRecurringJob
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(name);
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(interval, TimeSpan.Zero);

            Services.TryAdd(new ServiceDescriptor(typeof(TJob), typeof(TJob), lifetime));

            var recurringOptions = new SnapRecurringJobOptions();
            configure?.Invoke(recurringOptions);

            Services.AddSingleton(new RecurringJobRegistration(
                name.Trim(),
                interval,
                static async (sp, ct) =>
                {
                    var job = sp.GetRequiredService<TJob>();
                    await job.ExecuteAsync(ct).ConfigureAwait(false);
                },
                recurringOptions));

            return this;
        }

        public ISnapLiteJobBuilder AddRecurringJob(
            string name,
            TimeSpan interval,
            Func<IServiceProvider, CancellationToken, Task> workItem,
            Action<SnapRecurringJobOptions>? configure = null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(name);
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(interval, TimeSpan.Zero);
            ArgumentNullException.ThrowIfNull(workItem);

            var recurringOptions = new SnapRecurringJobOptions();
            configure?.Invoke(recurringOptions);

            Services.AddSingleton(new RecurringJobRegistration(
                name.Trim(),
                interval,
                workItem,
                recurringOptions));

            return this;
        }

        public ISnapLiteJobBuilder AddDeadLetterHandler<
            [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] THandler>(
            ServiceLifetime lifetime = ServiceLifetime.Scoped)
            where THandler : class, ISnapDeadLetterHandler
        {
            Services.TryAddEnumerable(new ServiceDescriptor(typeof(ISnapDeadLetterHandler), typeof(THandler), lifetime));
            return this;
        }
    }
}
