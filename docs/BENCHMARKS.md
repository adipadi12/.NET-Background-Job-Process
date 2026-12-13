# Benchmarks and failure recovery

## CPU workload

Measured on December 11, 2026, with Docker Engine 29.9.2 on CachyOS. The host was an AMD Ryzen 7 7700X with eight physical cores, 16 logical CPUs, and 31 GiB RAM. Each worker had two execution slots and no CPU quota. The API and workers used ASP.NET Core 10.0.16. PostgreSQL 17 and Redis 7.4 ran on the same host.

Run on an idle TaskForge stack:

```sh
python3 scripts/benchmark.py --jobs 64 --iterations 150000000 --repetitions 2
```

Each configuration warmed up with eight jobs. A timed batch submitted 64 identical CPU jobs with the same scheduled release, three seconds in the future. Each job performed 150 million iterations. Elapsed time runs from release to the last committed completion. Latency runs from release to each job's committed completion, excluding the intentional three-second schedule delay. p95 is the nearest-rank percentile. Execution time runs from the worker's claim to the time it starts saving its final outcome. The script verifies that all jobs complete in one attempt and prints JSON lines.

| Worker replicas | Slots | Run | Elapsed | Completed jobs/sec | Mean latency | p95 latency | Mean execution |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 2 | 1 | 6.033 s | 10.61 | 3,206 ms | 5,840 ms | 175 ms |
| 1 | 2 | 2 | 6.489 s | 9.86 | 3,445 ms | 6,279 ms | 183 ms |
| 2 | 4 | 1 | 3.084 s | 20.75 | 1,690 ms | 3,011 ms | 177 ms |
| 2 | 4 | 2 | 3.026 s | 21.15 | 1,633 ms | 2,937 ms | 175 ms |
| 4 | 8 | 1 | 1.659 s | 38.58 | 946 ms | 1,637 ms | 181 ms |
| 4 | 8 | 2 | 1.689 s | 37.90 | 971 ms | 1,630 ms | 181 ms |

Mean throughput was 10.24, 20.95, and 38.24 jobs/sec respectively. Four workers delivered 3.74× the throughput of one. Individual attempt duration stayed within 175–183 ms on average while batch latency fell. That pattern is consistent with CPU-slot capacity and queueing dominating this workload. At four workers, the eight slots were close to the host's physical core count and throughput was about 8.7% below twice the two-worker result. Shared CPU, PostgreSQL claim and outcome commits, Redis round trips, and the 100 ms dispatcher/idle poll cadence all contribute overhead. These runs did not isolate their individual costs.

The results cover a single host, a small number of repetitions, and a deliberately CPU-heavy handler. They establish replica scaling for this setup. Saturation under short jobs or a dashboard with many concurrent viewers would require separate measurements.

## Worker crash recovery

```sh
docker compose up -d --no-deps --scale worker=2 worker
python3 scripts/failure_demo.py
```

The script submits a one-billion-iteration job, waits for the API to report its active worker, and sends that container `SIGKILL`. It checks the persisted event sequence and verifies that the surviving worker finishes attempt two. It restores the killed container at the end.

The measured run used the default 15-second lease. Job `26cc35af-3f25-4707-bc36-150024e82a09` completed **17.08 seconds after the kill**.

| Event | Elapsed from first claim |
| --- | ---: |
| First attempt entered Running | 0.00 s |
| Dispatcher recorded lease expiry and Retrying | 15.08 s |
| Retry became Queued | 15.80 s |
| Surviving worker claimed attempt two | 15.82 s |
| Attempt two completed | 17.04 s |

The durable event sequence was `Pending → Queued → Running → Retrying → Queued → Running → Completed`. The first attempt left no result. The second stored the result and the final outcome.

A separate check on a fresh Compose stack stopped Redis before submitting a SHA-256 job. The API accepted the job and PostgreSQL retained its `Queued` state while Redis was unavailable. After Redis restarted, the job completed in one attempt and returned the expected digest. The Testcontainers suite also exercises rebuilding a deleted stream entry.
