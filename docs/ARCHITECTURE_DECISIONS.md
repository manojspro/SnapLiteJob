# SnapLiteJob — Architecture Decision Log (ADR)

This log records every core engineering decision made while building SnapLiteJob v1.0.0 and the rationale behind it.

## ADR-001: Zero Third-Party Dependencies & Built-In SDK Source Link

- **Decision:** Depend only on minimal `Microsoft.Extensions.*.Abstractions` + `Microsoft.Extensions.Options`, and rely on the built-in .NET 8+/10+ SDK Source Link instead of `Microsoft.SourceLink.GitHub`.
- **Why:** Eliminates transitive security advisories (such as `GHSA-23fw-v26w-5fgq` on `Microsoft.Build.Tasks.Git` 8.0.0), keeps binary footprint minimal, and avoids dependency diamond conflicts in consumer apps.

## ADR-002: 100% Native AOT & Trimming Compatibility (Zero Reflection)

- **Decision:** Bind strongly typed jobs (`ISnapJob<TPayload>`) and recurring jobs (`ISnapRecurringJob`) via static generic closures and explicit DI registration rather than assembly scanning or `MethodInfo.Invoke`.
- **Why:** Full Native AOT and IL trimming compatibility (`<IsAotCompatible>true</IsAotCompatible>`) with zero cold-start reflection overhead for serverless, microservices, and containers.

## ADR-003: Fresh `IServiceScope` Per Attempt (Including Retries)

- **Decision:** Create `await using var scope = _scopeFactory.CreateAsyncScope()` inside the retry loop on *every* attempt.
- **Why:** Prevents `ObjectDisposedException` when using scoped services like EF Core `DbContext` in background tasks, and guarantees that dirty/failed entity tracking state from attempt #1 never leaks into attempt #2.

## ADR-004: Both DI (`ISnapDeadLetterHandler`) & Inline (`OnDeadLetterAsync`) Dead-Letter Hooks Run in Isolation

- **Decision:** When a job exhausts all retries, invoke all registered `ISnapDeadLetterHandler` implementations (in a fresh `AsyncServiceScope`) *and* `options.OnDeadLetterAsync`, catching and logging any handler exception independently.
- **Why:** Failed jobs never silently disappear, dead-letter handlers get a clean `DbContext` scope to persist failures, and a buggy dead-letter handler can never crash a background worker thread.

## ADR-005: Fail-Fast Queue Rejection on Graceful Shutdown

- **Decision:** Once `IHostedService.StopAsync` begins, `EnqueueAsync` and `ScheduleAsync` throw `InvalidOperationException` and `TryEnqueue` returns `false`, while existing queued and in-flight jobs drain cleanly up to `ShutdownDrainTimeout`.
- **Why:** Prevents callers from believing new work was accepted during Kubernetes pod termination (`SIGTERM`) while ensuring already-accepted work finishes cleanly without data loss.

## ADR-006: Scoped Default Lifetime for Typed & Recurring Jobs

- **Decision:** Register `ISnapJob<TPayload>` and `ISnapRecurringJob` as `ServiceLifetime.Scoped` by default (with an optional override parameter).
- **Why:** Matches ASP.NET Core and EF Core `DbContext` defaults, preventing captive-dependency bugs out of the box.

## ADR-007: Distinct Per-Job Timeout vs. Host Shutdown Cancellation

- **Decision:** Link a per-job `CancellationTokenSource(timeout, timeProvider)` with the worker's execution token. When only the timeout fires, convert it to `TimeoutException` (eligible for retry); when host shutdown fires, stop cleanly without burning retries.
- **Why:** Distinguishes transient slow downstream calls (which should retry) from intentional container shutdowns (which should exit cleanly).

## ADR-008: Single-Loop `PriorityQueue` Delayed Scheduler

- **Decision:** Store delayed jobs in a bounded, lock-protected `PriorityQueue` drained by one background dispatcher loop instead of spawning one `Task.Delay` per scheduled job.
- **Why:** Scales cleanly to thousands of delayed jobs without timer/task explosion, clamps long delays safely, and runs deterministically with `TimeProvider`.

## ADR-009: Drift-Free Queue Depth Metrics via `ObservableUpDownCounter`

- **Decision:** Expose `snaplitejob.jobs.queued` and `snaplitejob.jobs.delayed` using `ObservableUpDownCounter<int>` reading real channel/queue counts rather than manual increment/decrement counters.
- **Why:** Guarantees 100% accurate metrics even when users configure `BoundedChannelFullMode.DropOldest` or `DropNewest` (where evicted items are never dequeued).

## ADR-010: `TimeProvider` Everywhere

- **Decision:** Inject `TimeProvider` (falling back to `TimeProvider.System`) into every delay, timeout, timestamp, and `PeriodicTimer`.
- **Why:** Enables 100% deterministic, zero-flakiness unit testing with `FakeTimeProvider` in milliseconds instead of waiting real seconds.
