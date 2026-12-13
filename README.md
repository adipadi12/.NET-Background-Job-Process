# TaskForge

TaskForge is a distributed background job processor built with .NET 10, ASP.NET Core, EF Core, PostgreSQL, Redis Streams, and React. Submit a job over HTTP, scale workers independently, and follow job attempts in the SignalR dashboard.

## Start locally

Install Docker Engine with Docker Compose. Python 3.11+ is needed for the benchmark and recovery scripts.

```sh
cp .env.example .env
docker compose up -d --build --wait
```

Open the monitor at [localhost:3000](http://127.0.0.1:3000). Sign in with `taskforge-local-reader` to inspect jobs or `taskforge-local-operator` to cancel and retry them. The API uses port 8080 by default. Set `API_PORT` and `DASHBOARD_PORT` in `.env` if those ports are occupied.

Submit a report and open its row in the monitor to see the result and event log.

```sh
curl -i http://127.0.0.1:8080/api/jobs \
  -H 'Authorization: Bearer taskforge-local-operator' \
  -H 'Idempotency-Key: sample-report-1' \
  -H 'Content-Type: application/json' \
  -d '{"type":"report","priority":"High","parameters":{"title":"Weekly sales","values":[18,32,25]}}'

curl -fsS http://127.0.0.1:8080/openapi/v1.json \
  -H 'Authorization: Bearer taskforge-local-reader'
```

```sh
docker compose up -d --no-deps --scale worker=4 worker
docker compose logs -f worker
docker compose down
```

`docker compose down` keeps the PostgreSQL and Redis volumes. The example credentials and loopback bindings are intended for local demonstration. Configure distinct random bearer tokens and place HTTPS in front of the dashboard and API for any shared deployment.

## Verify and measure

```sh
dotnet test --configuration Release
cd dashboard && npm ci && npm run build
```

The tests use real PostgreSQL and Redis containers through Testcontainers. They require a running Docker daemon and a .NET 10 SDK with the ASP.NET Core runtime. Dashboard development requires Node.js 22.12+ or a supported later version.

From the repository root with Compose running and at least one worker available:

```sh
python3 scripts/benchmark.py
docker compose up -d --no-deps --scale worker=2 worker
python3 scripts/failure_demo.py
```

The benchmark restores the original replica count. The failure demonstration sends `SIGKILL` to the container running a test job, checks that the job completes on its second attempt, and restarts the stopped container. Export `API_PORT` and `OPERATOR_TOKEN` if you changed them, or set `TASKFORGE_URL` for a different API base URL.

## Reference

- [Architecture and implementation milestones](docs/ARCHITECTURE.md)
- [API and handler contracts](docs/API.md)
- [Generated PostgreSQL schema](docs/schema.sql)
- [Benchmark results and worker crash demonstration](docs/BENCHMARKS.md)
- [Learning guide](LEARNING.md)
- [Interview questions and implementation exercises](INTERVIEW.md)
- [GitHub Actions workflow](.github/workflows/ci.yml)

The Compose configuration supports `WORKER_CONCURRENCY` (default 2 per worker), `LEASE_SECONDS` (15), and `REPUBLISH_SECONDS` (60). Pass `OTEL_EXPORTER_OTLP_ENDPOINT` to send metrics and traces to an OTLP collector reachable from the containers. The default transport is gRPC. For an HTTP receiver, set `OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf` and supply the collector's base URL. The dashboard reads its metrics from PostgreSQL and runs with the bundled services alone. [OTLP exporter configuration](https://opentelemetry.io/docs/languages/sdk-configuration/otlp-exporter/)
