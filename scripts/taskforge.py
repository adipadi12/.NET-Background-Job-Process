"""Small stdlib client shared by the benchmark and crash demonstration."""
import json
import os
import subprocess
import time
from datetime import datetime
from pathlib import Path
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_TOKEN = "taskforge-local-operator"
BASE = os.environ.get("TASKFORGE_URL", f"http://127.0.0.1:{os.environ.get('API_PORT', '8080')}")
TOKEN = os.environ.get("OPERATOR_TOKEN", DEFAULT_TOKEN)
TERMINAL = {"Completed", "Failed", "Cancelled", "DeadLettered"}


def call(path, body=None, key=None):
    headers = {"Authorization": f"Bearer {TOKEN}"}
    if key:
        headers["Idempotency-Key"] = key
    if body is not None:
        headers["Content-Type"] = "application/json"
    request = Request(f"{BASE}{path}", data=None if body is None else json.dumps(body).encode(), headers=headers)
    with urlopen(request, timeout=10) as response:
        return json.load(response)


def compose(*args, capture=False):
    return subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True,
                          text=True, capture_output=capture).stdout


def docker(*args, capture=False):
    return subprocess.run(["docker", *args], cwd=ROOT, check=True,
                          text=True, capture_output=capture).stdout


def until(check, timeout=90, interval=0.1):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        current = check()
        if current:
            return current
        time.sleep(interval)
    raise TimeoutError(f"Condition not met within {timeout} seconds")


def job_time(value):
    return datetime.fromisoformat(value)
