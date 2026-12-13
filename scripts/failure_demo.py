#!/usr/bin/env python3
"""Kill the worker holding a real job lease and verify that a second attempt completes."""
import json
import time
from uuid import uuid4

from taskforge import TERMINAL, call, compose, docker, until


def running(path):
    detail = call(path)
    return detail if detail["job"]["state"] == "Running" else None


def finished(path):
    detail = call(path)
    return detail if detail["job"]["state"] in TERMINAL else None


def main():
    containers = compose("ps", "-q", "worker", capture=True).split()
    if not containers:
        raise RuntimeError("Start at least one Compose worker.")
    identities = {docker("inspect", "-f", "{{.Config.Hostname}}", container, capture=True).strip(): container
                  for container in containers}

    job = call("/api/jobs", {"type": "cpu", "parameters": {"iterations": 1_000_000_000},
                            "timeoutSeconds": 90, "maxAttempts": 3}, uuid4().hex)
    path = f"/api/jobs/{job['id']}"
    active = until(lambda: running(path), timeout=30, interval=.025)
    hostname = active["workerId"].rsplit("-", 1)[0]
    victim = identities[hostname]
    print(f"Killing worker {victim[:12]} while job {job['id']} is Running", flush=True)
    started = time.monotonic()
    docker("kill", "--signal=KILL", victim, capture=True)
    try:
        if len(containers) == 1:
            docker("start", victim, capture=True)
        detail = until(lambda: finished(path), timeout=90)
        events = call(f"{path}/logs")
        assert detail["job"]["state"] == "Completed", detail
        assert detail["job"]["attempts"] == 2, detail
        assert [event["state"] for event in events] == [
            "Pending", "Queued", "Running", "Retrying", "Queued", "Running", "Completed"
        ], events
        assert any(event["message"] == "Worker lease expired." for event in events), events
        print(json.dumps({"job": job["id"], "kill_to_completion_s": round(time.monotonic() - started, 2),
                          "events": [{"state": event["state"], "at": event["at"], "message": event["message"]}
                                     for event in events]}, indent=2))
    finally:
        docker("start", victim, capture=True)


if __name__ == "__main__":
    main()
