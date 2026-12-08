using System.Text.Json.Serialization;
using SnapLiteJob;

var builder = WebApplication.CreateSlimBuilder(args);

builder.Services.ConfigureHttpJsonOptions(options =>
{
    options.SerializerOptions.TypeInfoResolverChain.Insert(0, SampleJsonContext.Default);
});

// 2-Line SnapLiteJob Drop-In Setup + Fluent Registrations (Zero DB, 100% Native AOT)
builder.Services.AddSnapLiteJob(options =>
    {
        options.MaxConcurrency = 4;
        options.QueueCapacity = 500;
        options.DefaultMaxRetries = 3;
        options.DefaultRetryBaseDelay = TimeSpan.FromMilliseconds(500);
        options.DefaultJobTimeout = TimeSpan.FromSeconds(15);
        options.ShutdownDrainTimeout = TimeSpan.FromSeconds(10);
    })
    .AddJob<SendWelcomeEmailJob, WelcomeEmailPayload>()
    .AddRecurringJob<HeartbeatRecurringJob>("heartbeat", TimeSpan.FromSeconds(30), r =>
    {
        r.RunOnStartup = true;
    })
    .AddDeadLetterHandler<LoggingDeadLetterHandler>();

var app = builder.Build();

app.MapGet("/", (ISnapJobQueue queue) =>
    Results.Ok(new QueueStatusResponse(queue.QueuedCount, queue.DelayedCount)));

app.MapPost("/jobs/email", async (WelcomeEmailPayload payload, ISnapJobQueue queue, CancellationToken ct) =>
{
    var jobId = await queue.EnqueueAsync(payload, cancellationToken: ct);
    return Results.Accepted($"/jobs/{jobId}", new JobAcceptedResponse(jobId.Value, "WelcomeEmail"));
});

app.MapPost("/jobs/delayed", async (ISnapJobQueue queue, CancellationToken ct) =>
{
    var jobId = await queue.ScheduleAsync(
        TimeSpan.FromSeconds(5),
        static async (sp, token) =>
        {
            var logger = sp.GetRequiredService<ILoggerFactory>().CreateLogger("DelayedSample");
            await Task.Delay(50, token);
            SampleLog.DelayedJobRan(logger);
        },
        new SnapJobOptions { JobName = "delayed-greeting" },
        ct);

    return Results.Accepted($"/jobs/{jobId}", new JobAcceptedResponse(jobId.Value, "DelayedGreeting"));
});

app.MapPost("/jobs/deadletter", async (ISnapJobQueue queue, CancellationToken ct) =>
{
    var jobId = await queue.EnqueueAsync(
        static (_, _) => throw new InvalidOperationException("Simulated downstream outage"),
        new SnapJobOptions
        {
            JobName = "always-fails-demo",
            MaxRetries = 2,
            RetryBaseDelay = TimeSpan.FromMilliseconds(200),
        },
        ct);

    return Results.Accepted($"/jobs/{jobId}", new JobAcceptedResponse(jobId.Value, "DeadLetterDemo"));
});

app.Run();

internal sealed record WelcomeEmailPayload(string Email, string Name);

internal sealed record QueueStatusResponse(int QueuedCount, int DelayedCount);

internal sealed record JobAcceptedResponse(string JobId, string JobType);

internal sealed class SendWelcomeEmailJob : ISnapJob<WelcomeEmailPayload>
{
    private readonly ILogger<SendWelcomeEmailJob> _logger;

    public SendWelcomeEmailJob(ILogger<SendWelcomeEmailJob> logger)
    {
        _logger = logger;
    }

    public async Task ExecuteAsync(WelcomeEmailPayload payload, CancellationToken cancellationToken)
    {
        await Task.Delay(100, cancellationToken);
        SampleLog.EmailSent(_logger, payload.Email);
    }
}

internal sealed class HeartbeatRecurringJob : ISnapRecurringJob
{
    private readonly ILogger<HeartbeatRecurringJob> _logger;

    public HeartbeatRecurringJob(ILogger<HeartbeatRecurringJob> logger)
    {
        _logger = logger;
    }

    public Task ExecuteAsync(CancellationToken cancellationToken)
    {
        SampleLog.Heartbeat(_logger, DateTimeOffset.UtcNow);
        return Task.CompletedTask;
    }
}

internal sealed class LoggingDeadLetterHandler : ISnapDeadLetterHandler
{
    private readonly ILogger<LoggingDeadLetterHandler> _logger;

    public LoggingDeadLetterHandler(ILogger<LoggingDeadLetterHandler> logger)
    {
        _logger = logger;
    }

    public Task HandleAsync(SnapDeadLetterContext context, CancellationToken cancellationToken)
    {
        SampleLog.DeadLetterCaptured(_logger, context.JobName, context.JobId.Value, context.AttemptsMade, context.Exception.Message);
        return Task.CompletedTask;
    }
}

internal static partial class SampleLog
{
    [LoggerMessage(Level = LogLevel.Information, Message = "Sent welcome email to {Email}.")]
    public static partial void EmailSent(ILogger logger, string email);

    [LoggerMessage(Level = LogLevel.Information, Message = "Recurring heartbeat tick at {Timestamp:O}.")]
    public static partial void Heartbeat(ILogger logger, DateTimeOffset timestamp);

    [LoggerMessage(Level = LogLevel.Information, Message = "Delayed greeting job executed.")]
    public static partial void DelayedJobRan(ILogger logger);

    [LoggerMessage(Level = LogLevel.Error, Message = "Dead-letter captured for '{JobName}' ({JobId}) after {Attempts} attempts: {Reason}")]
    public static partial void DeadLetterCaptured(ILogger logger, string jobName, string jobId, int attempts, string reason);
}

[JsonSerializable(typeof(WelcomeEmailPayload))]
[JsonSerializable(typeof(QueueStatusResponse))]
[JsonSerializable(typeof(JobAcceptedResponse))]
internal sealed partial class SampleJsonContext : JsonSerializerContext;
