# Architecture and implementation plan

```mermaid
flowchart LR
    Browser[React dashboard] -->|REST and SignalR| API[ASP.NET Core API]
    API -->|Jobs, dispatch schedule, events| DB[(PostgreSQL)]
    API -->|Publish due jobs| Redis[(Redis Streams)]
    Redis -->|Consumer group delivery| Workers[Independent .NET workers]
    Workers -->|Claims, leases, attempts, results, heartbeats| DB
    Workers -->|Acknowledge deliveries| Redis
```

## Milestone verification

| Milestone | Evidence |
| --- | --- |
| 1. ASP.NET Core API and PostgreSQL | Fresh Compose startup applied the [initial migration](schema.sql). Readiness and authenticated OpenAPI returned successfully. |
| 2. Job persistence and state machine | Unit and Testcontainers tests cover legal transitions, validation, reads, cancellation and concurrent idempotent submissions. |
| 3. Redis-based queue | Testcontainers verifies scheduled publication to all three streams, serial priority selection, publication deduplication and rebuilding a deleted entry. |
| 4. Background workers | Tests observe concurrent slots and verify the results of all five registered handlers through HTTP. |
| 5. Reliability and retries | Tests cover lease expiry, running cancellation, timeouts and dead-lettering. Compose checks recovered jobs after worker `SIGKILL` and a Redis outage. |
| 6. Monitoring dashboard | Chromium verified authentication, SignalR refresh, job details and logs, filters, worker availability and mobile layout. A temporary OTLP/HTTP receiver received API and worker traces and all five worker metrics. |
| 7. Load and failure testing | The [benchmark report](BENCHMARKS.md) records two measured runs each at one, two and four replicas and the timed crash drill. |
| 8. Documentation and cleanup | The [README](../README.md) links the schema, API reference, learning and interview guides. The [GitHub Actions workflow](../.github/workflows/ci.yml) runs tests, builds the dashboard, checks the Compose endpoints and runs the crash drill. The workflow commands were verified locally. |

## Submission, delivery, and execution

```mermaid
sequenceDiagram
    actor Client
    participant API
    participant PG as PostgreSQL
    participant Dispatch as API dispatcher
    participant Redis as Redis Streams
    participant Worker
    participant Browser as Dashboard

    Client->>API: POST /api/jobs + idempotency key
    API->>PG: Save Pending job and submission event
    API-->>Client: 201 Created + status URL
    Dispatch->>PG: Commit due job as Queued with delivery ID and publish timestamp
    Dispatch->>Redis: Insert stream entry for that delivery ID
    Dispatch->>PG: Set next publication check
    Worker->>Redis: XREADGROUP
    Worker->>PG: Claim Queued job and commit Running + lease + attempt
    loop While attempt owns the lease
        Worker->>PG: Check for cancellation and renew the lease
    end
    alt Attempt finishes
        Worker->>PG: Commit outcome, event, and result
        Worker->>Redis: XACK + XDEL
    else Worker dies
        Dispatch->>PG: Expire lease and commit Retrying or DeadLettered
        Dispatch->>Redis: Publish new delivery ID when retry is due
    end
    API-->>Browser: SignalR refresh notification
    Browser->>API: Read status, metrics, and logs over REST
    API->>PG: Query authoritative records
```

| Component | Responsibility |
| --- | --- |
| API | Validates bearer credentials, request shape and handler parameters. Writes jobs, exposes management and metrics, and hosts the dispatcher and SignalR hub. |
| PostgreSQL | Stores the job, delivery ID, lease, result, event history and idempotency key. Stores worker heartbeats. EF applies the checked-in migration during API startup. |
| Dispatcher | Polls for due work and expired leases. Uses a job's `Queued` state and `PublishAt` as an outbox stored on the job row. |
| Redis | One stream per priority and one consumer group per stream. A Lua script deduplicates publications for an existing delivery, and another acknowledges and removes processed entries. |
| Workers | Each process starts configurable concurrent consumer slots. Each slot claims one job at a time, executes the handler, and persists the outcome. |
| Dashboard | Reads authenticated REST endpoints. SignalR requests a fresh snapshot every two seconds. The client polls while reconnecting. |

## Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> Queued
    Pending --> Cancelled
    Queued --> Running
    Queued --> Cancelled
    Running --> Completed
    Running --> Failed
    Running --> Retrying
    Running --> Cancelled
    Running --> DeadLettered
    Retrying --> Queued
    Retrying --> Cancelled
    Failed --> Retrying: manual
    DeadLettered --> Retrying: manual
```

A running cancellation sets `CancelRequested` and records an event. The worker's lease-renewal loop observes the flag within one second under normal database response times. The final transaction checks it again, so a completed cancellation request wins over an uncommitted result. Timeout, interruption, and lease expiry consume an attempt and use exponential backoff with jitter. Invalid media or CSV data produces a permanent `Failed` state. Exhausted transient attempts produce `DeadLettered`. Manual retry resets the per-cycle retry budget and preserves the total attempts and event history.

## Transaction and failure boundaries

- Submission commits a job and its event in one EF transaction. PostgreSQL enforces the unique idempotency key, including submissions that race. An identical replay returns the existing job. A different request using the key returns HTTP 409.
- A due job enters `Queued` with a new delivery ID and an immediately due `PublishAt` in the same commit as its event. If Redis is unavailable or the dispatcher exits before publication, the job remains eligible. If Redis accepts the message before a dispatcher crash, the Lua script recognizes the same delivery ID. A queued job is checked again on the republish interval, which also rebuilds entries after Redis data loss.
- Workers use optimistic concurrency on `Version` to claim a job once per delivery and to fence out writes from stale attempts. Lease renewal updates the version. A worker must still match the running state, attempt number, delivery ID and lease to commit. A cancellation or recovery that commits first invalidates a stale update.
- Workers use `XAUTOCLAIM` periodically to revisit pending Redis entries. The current PostgreSQL state decides whether the delivery still represents work. If a worker exits after saving its result and before acknowledging, a later consumer acknowledges the stale message without committing another result. If it exits before saving, the dispatcher recovers the expired lease and schedules a fresh delivery. [Redis consumer groups](https://redis.io/docs/latest/develop/use-cases/streaming/), [XAUTOCLAIM](https://redis.io/docs/latest/commands/xautoclaim/)
- The built-in handlers compute results from their input and have no external writes. PostgreSQL is the only place that stores a result. A worker can run a handler and crash before its outcome commits, so another worker can execute the same input again. TaskForge provides at-least-once delivery for eligible jobs while services recover, with finite retries and cancellation. Exactly-once execution would require atomically coupling all effects to the durable commit. An external side effect needs its own idempotency key or transactional boundary.

## Operational scope

Compose runs one API instance with a dispatcher and a SignalR hub. Scale the worker service independently. Each worker heartbeat is written every two seconds and becomes unavailable after eight seconds. A graceful stop cancels its running work cooperatively, tries to persist the outcome and publishes a final heartbeat. A force kill leaves lease recovery to the dispatcher. PostgreSQL connectivity controls the readiness endpoint, so the API can accept work during a Redis incident.

Priority is best-effort. A worker checks High, Normal, then Low for new messages, but a job already in progress keeps its slot. Sustained high-priority traffic can starve lower priorities. Redis has AOF enabled and the PostgreSQL outbox is the recovery path when Redis loses delivery state.

The included deployment assumes a trusted local network and synchronized clocks. Reader and operator credentials are shared at the installation level. Job records, events, and idempotency keys persist. A long-running installation needs a retention policy and database backups. The fixed polling intervals and flat worker registry are sized for the portfolio workload.
