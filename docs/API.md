# HTTP API and monitoring protocol

The local base URL is `http://127.0.0.1:8080`. The dashboard uses same-origin routes through its Nginx proxy. Send `Authorization: Bearer <token>` for API, OpenAPI and SignalR requests.

| Method and path | Access | Behavior |
| --- | --- | --- |
| `GET /health` | Public | PostgreSQL readiness. Returns 200 or 503. |
| `GET /openapi/v1.json` | Reader | OpenAPI JSON with bearer authentication and endpoint schemas. |
| `POST /api/jobs` | Operator | Submit a job. Returns 201 and a `Location` header, or 200 for a matching replay. |
| `GET /api/jobs` | Reader | List with optional `state`, `type`, `priority`, `page`, and `pageSize`. |
| `GET /api/jobs/{id}` | Reader | Job summary, parsed JSON result and current worker ID. |
| `GET /api/jobs/{id}/logs` | Reader | Durable lifecycle events in ascending ID order. |
| `POST /api/jobs/{id}/cancel` | Operator | Returns 202 after cancelling or recording a cancellation request. |
| `POST /api/jobs/{id}/retry` | Operator | Returns 202 after starting a new retry cycle for a failed or dead-lettered job. |
| `GET /api/workers` | Reader | Recent worker heartbeats, active slots, concurrency and availability. |
| `GET /api/metrics` | Reader | State counts, queue depth, timing, failure rate, utilization and throughput buckets. |
| `/hubs/monitor` | Reader | SignalR sends a `refresh` notification to connected clients every two seconds. |

An operator token can use all reader routes. A missing or invalid token returns 401. A reader attempting a mutation receives 403. Unknown job IDs return 404. Unavailable actions and idempotency conflicts return 409. Invalid input returns 400, and oversized bodies can return 413.

## Submission

```json
{
  "type": "csv",
  "parameters": { "csv": "amount\n12.5\n7.5" },
  "priority": "Normal",
  "scheduledAt": "2027-01-01T09:00:00+05:30",
  "maxAttempts": 3,
  "timeoutSeconds": 30
}
```

Only `type` and `parameters` are required. Priority defaults to `Normal` and also accepts `Low` and `High`. Omit `scheduledAt` to run as soon as a worker can claim the job. A past timestamp is immediately eligible. Future time is limited to one year from submission and converted to UTC. `maxAttempts` accepts 1–10 per retry cycle, and `timeoutSeconds` accepts 1–300 per attempt. The body limit is 512 KiB.

An optional `Idempotency-Key` header accepts 1–128 letters, digits, dashes, underscores or dots. Replays must use the same handler, priority, instant and options. The fingerprint normalizes top-level parameter ordering and preserves JSON numeric representations. Keys are installation-wide and survive restarts.

| Type | Parameters | Result |
| --- | --- | --- |
| `image-resize` | `base64` PNG or JPEG, `width` and `height` integers from 1–512 | Proportional JPEG bounded by the requested dimensions, returned with dimensions and base64 data. Input is limited to 256 KiB and four million pixels. |
| `csv` | `csv` text with one header named `amount` and one decimal per row | Row count and sum. Text is limited to 128 Ki characters and amounts to ±1 billion. |
| `checksum` | `base64` file contents, at most 256 KiB | Lowercase SHA-256 hex digest. |
| `cpu` | `iterations` integer from 1–2,000,000,000 | Deterministic synthetic arithmetic checksum and iteration count. |
| `report` | `title` of 1–100 characters and `values` array of 1–1000 decimals within ±1 billion | Title, count, minimum, maximum, mean and sum as JSON. |

Handlers take inline values. They have no shell, code execution, network, or server file access. The server checks payload shape at submission and reports invalid file or CSV contents as a job failure.

## Listing, logs, and metrics

List pagination defaults to `page=1&pageSize=25` and caps the page size at 100. List order is newest first with job ID as a tie-breaker. The response contains `items`, `page`, `pageSize` and `total`. Use the enum names from the [state diagram](ARCHITECTURE.md#lifecycle) for state filters. Log pagination defaults to `after=0&limit=100`. Send the last event ID as `after` for the next page. Logs include attempt number and duration where applicable.

Queue depth counts jobs in `Queued`; the state counts also expose scheduled pending work and retrying work. Jobs per second is completed jobs divided by 300 over the trailing five minutes. Failure rate is jobs ending in `Failed` or `DeadLettered` divided by terminal jobs in that window. Latency is time from submission to terminal state and includes intentional scheduling. Execution duration and queue wait use their corresponding attempt and claim events. Throughput is based on 30-second buckets, with partial buckets at the window boundaries. Worker utilization uses active slots divided by configured slots among available workers, based on their latest heartbeats.

OTLP exports ASP.NET Core spans and worker attempt spans, plus `taskforge.attempts`, `taskforge.attempt.duration`, `taskforge.queue.wait`, `taskforge.job.latency`, and `taskforge.worker.utilization`. Metric outcome and type labels have bounded cardinality. Job IDs are recorded on worker spans and structured logs for diagnosis. The dashboards and external telemetry serve different time windows and aggregation needs, so they can report different instantaneous values.
