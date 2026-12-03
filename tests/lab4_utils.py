"""Shared helpers for the lab 4 tests (task queue + worker pool; cluster built by k8s/deploy.sh)."""

import http.client
import time
from typing import Any
from urllib.parse import urlsplit

from prometheus_client.parser import text_string_to_metric_families

from tests.conftest import BASE_URL, RESULTS_DIR, send_http
from tests.lab3_utils import MAX_REPLICAS, NAMESPACE, ROLLOUT_TIMEOUT_SECONDS, get_kubectl_json, get_pods, run_kubectl

LAB4_DIR = RESULTS_DIR / "lab4"
WORKER_IMAGE = "surgery-queue-worker:lab4"
WORKER_METRICS_PORT = 9100
DB_POD = "db-0"

# Variant 11.
MAX_WORKERS = MAX_REPLICAS  # R from lab 3
POLL_INTERVAL_MS = 100
LEASE_SECONDS = 5

TASK_WAIT_TIMEOUT_SECONDS = 300
TASK_POLL_SECONDS = 0.5
QUEUE_IDLE_TIMEOUT_SECONDS = 300


def run_psql(sql: str) -> str:
    # SQL goes in as $0 so it needs no shell quoting; credentials come from the pod's own env.
    return run_kubectl(
        "exec", "-n", NAMESPACE, DB_POD, "-c", "postgres", "--",
        "sh", "-c", 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -tAc "$0"', sql,
    )


def scale_worker_deployment(replicas: int) -> None:
    run_kubectl("scale", "deployment/worker", "-n", NAMESPACE, f"--replicas={replicas}")
    run_kubectl(
        "rollout", "status", "deployment/worker", "-n", NAMESPACE, f"--timeout={ROLLOUT_TIMEOUT_SECONDS}s",
        timeout=ROLLOUT_TIMEOUT_SECONDS + 10,
    )
    deadline = time.monotonic() + ROLLOUT_TIMEOUT_SECONDS
    while len(get_pods("worker")) != replicas or len(get_terminating_worker_pods()) > 0:
        assert time.monotonic() < deadline, f"worker pods did not settle at {replicas}"
        time.sleep(1)


def get_terminating_worker_pods() -> list[dict[str, Any]]:
    pods = get_kubectl_json("get", "pods", "-n", NAMESPACE, "-l", "app=worker")["items"]

    return [p for p in pods if "deletionTimestamp" in p["metadata"]]


def get_worker_metrics_text(pod: str) -> str:
    """The worker's /metrics as seen inside its pod (the image has python, not curl)."""
    script = (
        "import urllib.request;"
        f"print(urllib.request.urlopen('http://127.0.0.1:{WORKER_METRICS_PORT}/metrics').read().decode())"
    )

    return run_kubectl("exec", "-n", NAMESPACE, pod, "-c", "worker", "--", "python", "-c", script)


def get_web_metrics_text() -> str:
    parsed = urlsplit(BASE_URL)
    conn = http.client.HTTPConnection(parsed.hostname, parsed.port or 80, timeout=5)
    try:
        conn.request("GET", "/metrics")

        return conn.getresponse().read().decode()
    finally:
        conn.close()


def get_metric_samples(text: str) -> dict[tuple[str, tuple[tuple[str, str], ...]], float]:
    """{(sample name, sorted labels): value} of a Prometheus text exposition."""
    return {
        (s.name, tuple(sorted(s.labels.items()))): s.value
        for family in text_string_to_metric_families(text)
        for s in family.samples
    }


def get_sample(samples: dict[tuple[str, tuple[tuple[str, str], ...]], float], name: str, **labels: str) -> float:
    return samples.get((name, tuple(sorted(labels.items()))), 0.0)


def get_queue_counts() -> dict[str, int]:
    counts = {}
    for status in ("queued", "running", "done", "failed"):
        code, page = send_http("GET", f"/tasks?status={status}&limit=1")

        assert code == 200, page

        counts[status] = page["total"]

    return counts


def wait_for_idle_queue(timeout_s: float = QUEUE_IDLE_TIMEOUT_SECONDS) -> None:
    """Waits until no task is queued or running (leftovers of earlier runs would skew the measurement)."""
    deadline = time.monotonic() + timeout_s
    while (counts := get_queue_counts())["queued"] or counts["running"]:
        assert time.monotonic() < deadline, f"queue not idle within {timeout_s} s: {counts}"
        time.sleep(1)


def wait_for_tasks_finished(task_ids: list[int], timeout_s: float = TASK_WAIT_TIMEOUT_SECONDS) -> list[dict[str, Any]]:
    """Polls GET /tasks/{id} until every task is done or failed; returns the final task bodies in id order."""
    deadline = time.monotonic() + timeout_s
    finished: dict[int, dict[str, Any]] = {}
    while len(finished) < len(task_ids):
        assert time.monotonic() < deadline, f"{len(task_ids) - len(finished)} task(s) unfinished after {timeout_s} s"
        for task_id in task_ids:
            if task_id in finished:
                continue
            code, task = send_http("GET", f"/tasks/{task_id}")

            assert code == 200, task

            if task["status"] in ("done", "failed"):
                finished[task_id] = task
        time.sleep(TASK_POLL_SECONDS)

    return [finished[task_id] for task_id in task_ids]
