# SnapLiteJob

Snappy, lightweight, simple yet powerful zero-DB background job handler for .NET — Hangfire simplicity without the database bloat. Gets your job done with minimal code and configuration.

[![NuGet Version](https://img.shields.io/nuget/v/SnapLiteJob.svg)](https://www.nuget.org/packages/SnapLiteJob)
[![NuGet Downloads](https://img.shields.io/nuget/dt/SnapLiteJob.svg)](https://www.nuget.org/packages/SnapLiteJob)
[![CI](https://github.com/manojspro/SnapLiteJob/actions/workflows/ci.yml/badge.svg)](https://github.com/manojspro/SnapLiteJob/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](./LICENSE)

**Docs & Guides:** [https://mprifact-hub.pages.dev/nuget/snap-lite-job](https://mprifact-hub.pages.dev/nuget/snap-lite-job)

---

## Why SnapLiteJob?

Most ASP.NET Core and Worker Service apps install heavy schedulers like Hangfire or Quartz.NET just to send emails, call webhooks, process uploads, or run periodic syncs—inheriting SQL/Redis job tables, schema migrations, and runtime reflection overhead.

**SnapLiteJob** gives you production-grade background jobs right in-process using modern .NET primitives (`System.Threading.Channels`, `PeriodicTimer`, `TimeProvider`, `System.Diagnostics.Metrics`) with:

- **Zero database & zero third-party dependencies** — depends only on minimal `Microsoft.Extensions.*.Abstractions`.
- **100% Native AOT & Trimming compatible** — zero runtime reflection, zero dynamic code generation.
- **Automatic fresh `IServiceScope` per attempt** — EF Core `DbContext` and scoped services never throw `ObjectDisposedException` or leak dirty state across retries.
- **Bounded backpressure & configurable concurrency** — control `QueueCapacity`, `BoundedChannelFullMode`, and `MaxConcurrency`.
- **Built-in resilience & dead-letter hooks** — exponential backoff + equal jitter, per-attempt `Timeout`, plus isolated `ISnapDeadLetterHandler` and `OnDeadLetterAsync` callbacks.
- **Delayed & recurring jobs** — `ScheduleAsync(...)` via a single-loop priority scheduler, and `PeriodicTimer` recurring jobs that never pile up overlapping runs.
- **Graceful Kubernetes shutdown** — rejects new work on `SIGTERM` and drains queued + in-flight jobs up to `ShutdownDrainTimeout`.
- **OpenTelemetry & .NET Aspire ready** — zero-allocation `[LoggerMessage]` logs and built-in `Meter` (`SnapLiteJobDiagnostics.MeterName`).
- **100% deterministic unit testing** — injects `TimeProvider` everywhere so retries, timeouts, and schedules test in milliseconds with `FakeTimeProvider`.

---

## Install

```bash
dotnet add package SnapLiteJob
```

Supports **`.NET 8`** and **`.NET 10+`** (multi-targeted `net8.0;net10.0`).

---

## 2-Line Quick Start

### 1. Register in `Program.cs`

```csharp
using SnapLiteJob;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSnapLiteJob(options =>
{
    options.MaxConcurrency = 4;
    options.QueueCapacity = 1_000;
    options.DefaultMaxRetries = 3;
    options.DefaultJobTimeout = TimeSpan.FromSeconds(30);
    options.ShutdownDrainTimeout = TimeSpan.FromSeconds(30);
    options.OnDeadLetterAsync = async (ctx, ct) =>
    {
        Console.Error.WriteLine($"Job {ctx.JobName} ({ctx.JobId}) failed after {ctx.AttemptsMade} attempts: {ctx.Exception.Message}");
    };
});
```

### 2. Enqueue from Any Endpoint or Service

```csharp
app.MapPost("/signup", async (SignupRequest req, ISnapJobQueue queue, CancellationToken ct) =>
{
    var jobId = await queue.EnqueueAsync(async (sp, token) =>
    {
        // Fresh DI scope per attempt — safe for EF Core DbContext & scoped services!
        var emailSender = sp.GetRequiredService<IEmailSender>();
        await emailSender.SendWelcomeAsync(req.Email, token);
    }, new SnapJobOptions { JobName = "welcome-email" }, ct);

    return Results.Accepted($"/jobs/{jobId}", new { JobId = jobId.Value });
});
```

---

## Strongly Typed Jobs, Delayed Jobs & Recurring Jobs

```csharp
// 1. Define a strongly typed job
public sealed record InvoicePayload(Guid OrderId);

public sealed class GenerateInvoiceJob(AppDbContext db) : ISnapJob<InvoicePayload>
{
    public async Task ExecuteAsync(InvoicePayload payload, CancellationToken ct)
    {
        // Scoped DbContext is freshly created and disposed per attempt
        await db.SaveChangesAsync(ct);
    }
}

// 2. Register typed jobs, recurring jobs, and DI dead-letter handlers (zero reflection!)
builder.Services.AddSnapLiteJob()
    .AddJob<GenerateInvoiceJob, InvoicePayload>()
    .AddRecurringJob("cache-cleanup", TimeSpan.FromMinutes(10), async (sp, ct) =>
    {
        var cache = sp.GetRequiredService<ICacheService>();
        await cache.PurgeExpiredAsync(ct);
    }, r => r.RunOnStartup = true)
    .AddDeadLetterHandler<DatabaseDeadLetterHandler>();

// 3. Enqueue immediately or schedule for later
await queue.EnqueueAsync(new InvoicePayload(orderId));
await queue.ScheduleAsync(TimeSpan.FromMinutes(15), new InvoicePayload(orderId));
```

---

## OpenTelemetry & .NET Aspire Metrics

Add `SnapLiteJobDiagnostics.MeterName` (`"SnapLiteJob"`) to your OpenTelemetry metrics builder:

```csharp
builder.Services.AddOpenTelemetry()
    .WithMetrics(metrics => metrics.AddMeter(SnapLiteJobDiagnostics.MeterName));
```

| Metric Instrument | Type | Description |
| :--- | :--- | :--- |
| `snaplitejob.jobs.enqueued` | Counter | Total jobs enqueued or scheduled |
| `snaplitejob.jobs.completed` | Counter | Total jobs completed successfully |
| `snaplitejob.jobs.retried` | Counter | Total retry attempts scheduled |
| `snaplitejob.jobs.failed` | Counter | Total jobs moved to dead-letter handling |
| `snaplitejob.jobs.queued` | ObservableUpDownCounter | Current immediate jobs waiting in queue |
| `snaplitejob.jobs.delayed` | ObservableUpDownCounter | Current delayed jobs awaiting dispatch |
| `snaplitejob.workers.active` | UpDownCounter | Workers currently executing a job |
| `snaplitejob.job.duration` | Histogram (`ms`) | Job execution duration in milliseconds |

---

## Honest Comparison

| Feature | SnapLiteJob | Hangfire | Quartz.NET | Raw `BackgroundService` |
| :--- | :---: | :---: | :---: | :---: |
| **Zero database required** | Yes | No (SQL/Redis) | Optional | Yes |
| **Zero 3rd-party dependencies** | Yes | No | No | Yes |
| **100% Native AOT compatible** | Yes | No | Partial | Yes |
| **Auto fresh DI scope per attempt** | Yes | Yes | Manual | Manual |
| **Retries + backoff + jitter** | Yes | Yes | Manual | Manual |
| **Dead-letter hooks** | Yes | Yes | Manual | Manual |
| **Graceful K8s shutdown drain** | Yes | Yes | Yes | Manual |
| **Built-in OTel / Aspire metrics** | Yes | Add-on | Add-on | Manual |
| **Survives process crash / restart** | No (in-memory) | Yes | Yes (with DB) | No |

> **When to choose Hangfire / Quartz.NET instead:** If your jobs *must* survive sudden server crashes, require a built-in web UI dashboard, or need distributed multi-node locking across pods, Hangfire or Quartz.NET (or a message broker) is the right tool. For the other 90% of apps that just want fast, resilient, zero-bloat in-process background jobs, choose **SnapLiteJob**.

---

## Architecture Decisions

Every engineering trade-off (zero reflection, per-attempt DI scopes, equal jitter math, drift-free gauges, graceful shutdown) is documented in [`docs/ARCHITECTURE_DECISIONS.md`](./docs/ARCHITECTURE_DECISIONS.md).

## License

MIT © [Manoj (`manojspro`)](./LICENSE)
