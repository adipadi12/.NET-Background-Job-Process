#!/usr/bin/env python3
"""Compare steady CPU job batches at one, two and four Compose worker replicas."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import json
import math
import statistics
from uuid import uuid4

from taskforge import TERMINAL, call, compose, job_time, until


def percentile(values, fraction):
    ordered = sorted(values)
    return ordered[math.ceil(len(ordered) * fraction) - 1]


def run(workers, jobs, iterations):
    def ready():
        online = [worker for worker in call("/api/workers") if worker["available"]]
        return online if len(online) == workers else None

    ready_workers = until(ready)
    # Release the workload together so submission overhead does not pace the workers.
    release = datetime.now(timezone.utc) + timedelta(seconds=3)
    workload = dict(type="cpu", parameters={"iterations": iterations}, scheduledAt=release.isoformat())
    with ThreadPoolExecutor(max_workers=12) as clients:
        ids = set(clients.map(lambda _: call("/api/jobs", workload, uuid4().hex)["id"], range(jobs)))
    if datetime.now(timezone.utc) >= release:
        raise RuntimeError("Submission missed the release time")

    def finished():
        items = call("/api/jobs?type=cpu&pageSize=100")["items"]
        batch = [item for item in items if item["id"] in ids]
        return batch if len(batch) == jobs and all(item["state"] in TERMINAL for item in batch) else None

    batch = until(finished, timeout=240)
    failures = [job for job in batch if job["state"] != "Completed" or job["attempts"] != 1]
    if failures:
        raise RuntimeError(f"Benchmark contained failures or retries: {failures}")
    durations = [(job_time(job["finishedAt"]) - job_time(job["startedAt"])).total_seconds() * 1000 for job in batch]
    latencies = [(job_time(job["finishedAt"]) - release).total_seconds() * 1000 for job in batch]
    elapsed = max(latencies) / 1000
    return dict(workers=workers, slots=sum(worker["concurrency"] for worker in ready_workers),
                jobs=jobs, iterations=iterations, elapsed_s=round(elapsed, 3),
                jobs_s=round(jobs / elapsed, 2), mean_latency_ms=round(statistics.mean(latencies)),
                p95_latency_ms=round(percentile(latencies, .95)), mean_execution_ms=round(statistics.mean(durations)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=64)
    parser.add_argument("--iterations", type=int, default=150_000_000)
    parser.add_argument("--repetitions", type=int, default=2)
    args = parser.parse_args()
    if not 1 <= args.jobs <= 100 or not 1 <= args.iterations <= 1_000_000_000 or args.repetitions < 1:
        parser.error("Use 1–100 jobs, 1–1,000,000,000 iterations and at least one repetition.")
    original = len(compose("ps", "-q", "worker", capture=True).split())
    if not original:
        parser.error("Start the Compose stack with at least one worker.")
    try:
        for workers in (1, 2, 4):
            compose("up", "-d", "--no-deps", "--scale", f"worker={workers}", "worker")
            run(workers, 8, args.iterations)
            for repetition in range(1, args.repetitions + 1):
                print(json.dumps({"run": repetition, **run(workers, args.jobs, args.iterations)}), flush=True)
    finally:
        compose("up", "-d", "--no-deps", "--scale", f"worker={original}", "worker")


if __name__ == "__main__":
    main()
