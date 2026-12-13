# Backend engineering with TaskForge

Follow a job from `POST /api/jobs` through the dispatcher, Redis, a worker slot, and the completed job detail. Submit a small report from the [README](README.md), open its log in the dashboard, and then find each transition in the code.

## Dependency injection

[Program.cs](src/TaskForge/Program.cs) registers dependencies in the host's service collection. ASP.NET Core resolves `ForgeDb` for a request and passes it to the matching minimal API handler. A hosted service such as [Worker](src/TaskForge/Worker.cs) lives for the process, so it receives an `IDbContextFactory<ForgeDb>` and opens a short-lived context for each operation.

```csharp
await using var db = await factory.CreateDbContextAsync(token);
var job = await db.Jobs.SingleOrDefaultAsync(item => item.Id == id, token);
```

This also lets each concurrent slot use its own change tracker and connection. The Redis connection multiplexer, on the other hand, is a singleton designed for concurrent reuse.

## Middleware and endpoint authorization

In [Program.cs](src/TaskForge/Program.cs), exception handling and status-code pages wrap the requests that follow them. Authentication reads the bearer token and attaches a principal. Authorization consults that principal and the endpoint's policy.

```csharp
app.UseExceptionHandler();
app.UseStatusCodePages();
app.UseAuthentication();
app.UseAuthorization();
```

[Api.cs](src/TaskForge/Api.cs) sets `.RequireAuthorization()` on `/api` and adds the `operator` policy on submit, cancel, and retry. Test the pipeline by making the same request with no token, a reader token, and an operator token.

## Entity Framework Core

[Model.cs](src/TaskForge/Model.cs) defines entities, indexes, and relationships. EF translates a LINQ query into PostgreSQL SQL when the query is materialized. `AsNoTracking()` avoids retaining objects for updates on read paths. Projection in `ListAsync` fetches the summary fields without pulling the potentially large payload or result into memory.

```csharp
jobs.Property(job => job.Version).IsConcurrencyToken();
jobs.HasIndex(job => job.IdempotencyKey).IsUnique();
```

The concurrency token tells EF to include the previously read version in updates. When the job changes between read and save, the update affects zero rows and EF throws `DbUpdateConcurrencyException`. In `ChangeAsync`, the API reloads the job and reevaluates whether the action is legal. The [migration](src/TaskForge/Migrations) creates the tables and indexes and [schema.sql](docs/schema.sql) shows the generated SQL.

## Async/await, tasks, and the thread pool

A `Task` represents an operation whose result or exception may arrive later. Awaiting incomplete database or Redis I/O returns control to the caller until the continuation can run. It frees the current thread to do other work. An async method can still hold a thread whenever it runs CPU-bound code.

In [Worker.cs](src/TaskForge/Worker.cs), the CPU and file-processing handlers run on the .NET thread pool. The number of consumer slots caps concurrent handlers in each worker process.

```csharp
result = await Task.Run(() => JobHandlers.Run(job.Type, job.Payload, execution.Token), execution.Token);
```

A pool thread stays busy for the duration of a CPU handler. Compare the mean execution time and throughput at each replica count in the [benchmark](docs/BENCHMARKS.md). Passing the token to `Task.Run` can prevent a queued work item from starting. Passing it to the handler lets a running loop check it and exit. The CPU handler checks every 4,096 iterations.

## Hosted background services

ASP.NET Core and the Generic Host start and stop `BackgroundService` instances. The worker runs the slots alongside a heartbeat loop.

```csharp
var slots = Enumerable.Range(0, options.Concurrency).Select(slot => ConsumeAsync(slot, token));
try { await Task.WhenAll(slots.Append(HeartbeatAsync(token))); }
catch (OperationCanceledException) when (token.IsCancellationRequested) { }
```

A host shutdown signals the stopping token. The worker links that token with an attempt timeout, stops taking new work, and gets a separate short budget to persist the attempt outcome and final heartbeat. `SIGKILL` bypasses this path. PostgreSQL still holds the lease.

## Redis consumer groups

[Delivery.cs](src/TaskForge/Delivery.cs) makes a stream per priority. `StreamReadGroupAsync` with `>` reads new group deliveries. Redis records each delivery in the group's pending entries list until acknowledgement.

```csharp
public Task<StreamEntry[]> ReadAsync(Priority priority, string consumer)
    => Redis.StreamReadGroupAsync(Key(priority), Group, consumer, ">", count: 1);
```

Each slot uses a distinct consumer name. `XAUTOCLAIM` lets another slot revisit delivery entries that have been idle. Commits and acknowledgements use different systems. The worker checks the database's current delivery ID and job state even when Redis offers it a message. [Redis Streams consumer groups](https://redis.io/docs/latest/develop/use-cases/streaming/)

## Database transactions and the outbox

`ClaimAsync` updates the job and inserts a running event through one `SaveChangesAsync` call. With a relational provider, EF commits those changes together. If another worker updated the job version first, both the losing state update and its event roll back.

The dispatcher stores its publication intent by doing the following in [Delivery.cs](src/TaskForge/Delivery.cs) before calling Redis.

```csharp
job.Move(JobState.Queued, now, "Ready for delivery.");
job.PublishAt = now;
```

The PostgreSQL transaction protects that intent. The Redis publish is a separate operation, so the dispatcher can repeat it after a failure between systems. The Redis publication script checks the delivery ID and inserts only if the entry is missing.

## Idempotency and message delivery guarantees

[Api.cs](src/TaskForge/Api.cs) fingerprints the normalized submission and persists it under a unique key. A client that loses its HTTP response can resend the same key and same payload to retrieve the original job. The unique index resolves the race between simultaneous submissions. A key with a different fingerprint is a conflict.

Execution has a second boundary. Redis may redeliver a message and an expired lease may trigger a fresh attempt. The five built-in handlers derive results entirely from bounded input. A repeated computation does not introduce an external write and an earlier attempt cannot overwrite a result after losing its lease. For a handler that charges a card or sends an email, give that external effect its own stable idempotency key and persist or reconcile the provider's acknowledgement.

## Distributed failure scenarios

| Failure | Durable evidence | What happens next |
| --- | --- | --- |
| API commits submission but HTTP response is lost | Job and submission key | A matching request retrieves the existing job. |
| Redis is down after a job becomes queued | Delivery ID and due publication timestamp | The dispatcher retries Redis publication. |
| Redis accepts a message before the dispatcher records progress | Queued job and Redis delivery index | A repeated publication finds the existing entry. |
| Worker is killed before commit | Running job and expiring lease | Dispatcher schedules a retry or dead-letters an exhausted job. |
| Worker commits before Redis acknowledgement and then stops | Outcome and attempt event | Another slot reclaims the Redis entry, sees its stale state, and acknowledges it. |
| Database becomes unavailable during execution | Last successful lease renewal | The worker interrupts the handler. When PostgreSQL returns, the dispatcher can recover the lease and resume delivery. |

Run [failure_demo.py](scripts/failure_demo.py) and compare the lease-expiry event with the worker's last heartbeat. The heartbeat shows process availability. The lease shows which attempt can commit a result for one job.
