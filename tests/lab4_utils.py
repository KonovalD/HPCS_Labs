"""Shared helpers for the lab 4 tests (task queue + worker pool; cluster built by k8s/deploy.sh)."""

import http.client
import json
import math
import re
import statistics
import subprocess
import threading
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import urlsplit

import pytest
from prometheus_client.parser import text_string_to_metric_families

from loadgen.task_generator import build_task_summary, run_task_loop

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
SERIES_TASKS = 300
SERIES_RATE = 100
LOCK_SAMPLE_SECONDS = 1.0
LOG_SINCE_MARGIN_SECONDS = 2
DONE_LOG_PATTERN = re.compile(r"Task (\d+) done by ")
EXPERIMENT_ENV = ("CLAIM_MODE", "STORE_MODE", "POLL_INTERVAL_MS", "FAIL_RATE", "PROCESS_PASSES")

# Lab 4 step 3: the primary key on task_results is temporarily replaced by a plain index, so duplicates can land.
DROP_RESULTS_PK_SQL = (
    "ALTER TABLE task_results DROP CONSTRAINT IF EXISTS task_results_pkey; "
    "CREATE INDEX IF NOT EXISTS ix_task_results_task_id ON task_results (task_id)"
)
# Duplicates must go before the key comes back; the oldest row of each task is kept.
RESTORE_RESULTS_PK_SQL = (
    "DELETE FROM task_results a USING task_results b WHERE a.task_id = b.task_id AND a.ctid > b.ctid; "
    "DROP INDEX IF EXISTS ix_task_results_task_id; "
    "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'task_results_pkey') THEN "
    "ALTER TABLE task_results ADD CONSTRAINT task_results_pkey PRIMARY KEY (task_id); END IF; END $$"
)
# Lab 4 steps 6-7.
SERIES_DIR = LAB4_DIR / "series"
PLOTS_DIR = LAB4_DIR / "plots"
SERIES_WORKERS = (1, 2, MAX_WORKERS)
WEB_REPLICAS = 2  # ~760 req/s in lab 3: worker fetches + task creation stay far below it
SINGLE_WORKER_RATE = 26  # tasks/s of one worker, 1 / 38 ms per task (stage 2)
DRAIN_SECONDS = 45  # the pre-filled queue lasts this long, so the 30 s window before it empties exists
X_WINDOW_SECONDS = 30
FILL_RATE = 200
SCRAPE_SETTLE_SECONDS = 12  # > scrape interval (5 s) + gauge refresh (5 s)

LOCK_WAITS_SQL = (
    "SELECT (SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock') || ',' || "
    "(SELECT count(*) FROM pg_locks WHERE NOT granted)"
)
TASK_POLL_SECONDS = 0.5
# Windows-side socket failures of the load generator (the request never reached the app, no task was created).
MAX_CONN_ERROR_SHARE = 0.005
FOLLOWER_STOP_SECONDS = 10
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
    wait_for_worker_pods(replicas)


def wait_for_worker_pods(replicas: int) -> None:
    """Waits until exactly `replicas` worker pods run and none is still terminating."""
    deadline = time.monotonic() + ROLLOUT_TIMEOUT_SECONDS
    while len(get_pods("worker")) != replicas or len(get_terminating_worker_pods()) > 0:
        assert time.monotonic() < deadline, f"worker pods did not settle at {replicas}"
        time.sleep(1)


def set_worker_env(**env: str | None) -> None:
    """`kubectl set env` on the worker Deployment (None removes the override); waits for the new pods."""
    replicas = len(get_pods("worker"))
    args = [f"{name}={value}" if value is not None else f"{name}-" for name, value in env.items()]
    run_kubectl("set", "env", "deployment/worker", "-n", NAMESPACE, *args)
    run_kubectl(
        "rollout", "status", "deployment/worker", "-n", NAMESPACE, f"--timeout={ROLLOUT_TIMEOUT_SECONDS}s",
        timeout=ROLLOUT_TIMEOUT_SECONDS + 10,
    )
    wait_for_worker_pods(replicas)


def reset_worker_env() -> None:
    """Back to worker-config values: SKIP LOCKED, idempotent store, T_poll of the variant, FAIL_RATE 0, 1 pass."""
    set_worker_env(**dict.fromkeys(EXPERIMENT_ENV))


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


def get_worker_pod_names() -> list[str]:
    return sorted(p["metadata"]["name"] for p in get_pods("worker"))


def build_since_time(started_at: datetime) -> str:
    return (started_at - timedelta(seconds=LOG_SINCE_MARGIN_SECONDS)).strftime("%Y-%m-%dT%H:%M:%SZ")


def get_worker_logs(pod: str, started_at: datetime) -> str:
    return run_kubectl(
        "logs", "-n", NAMESPACE, pod, "-c", "worker", f"--since-time={build_since_time(started_at)}", timeout=120,
    )


def get_done_log_counts(logs: list[str], task_ids: set[int]) -> Counter:
    """How many times each task of the series is logged as done, over all worker logs."""
    counts: Counter = Counter()
    for text in logs:
        counts.update(int(m) for m in DONE_LOG_PATTERN.findall(text) if int(m) in task_ids)

    return counts


def get_summed_samples(pods: list[str]) -> dict[tuple[str, tuple[tuple[str, str], ...]], float]:
    """Worker metric samples summed over pods (pod labels are not part of the exposition)."""
    total: dict[tuple[str, tuple[tuple[str, str], ...]], float] = {}
    for pod in pods:
        for key, value in get_metric_samples(get_worker_metrics_text(pod)).items():
            total[key] = total.get(key, 0.0) + value

    return total


def build_histogram_quantile(
    before: dict[tuple[str, tuple[tuple[str, str], ...]], float],
    after: dict[tuple[str, tuple[tuple[str, str], ...]], float],
    q: float, step: str,
) -> float | None:
    """histogram_quantile() over the bucket increase of worker_task_duration_seconds{step=...}, as Prometheus does it."""
    buckets = []
    for (name, labels), value in after.items():
        label_map = dict(labels)
        if name == "worker_task_duration_seconds_bucket" and label_map.get("step") == step:
            buckets.append((float(label_map["le"]), value - before.get((name, labels), 0.0)))
    buckets.sort()
    if not buckets or buckets[-1][1] <= 0:
        return None

    rank = q * buckets[-1][1]
    lower_bound, lower_count = 0.0, 0.0
    for upper_bound, count in buckets:
        if count >= rank:
            if math.isinf(upper_bound):
                return lower_bound

            return lower_bound + (upper_bound - lower_bound) * (rank - lower_count) / (count - lower_count)
        lower_bound, lower_count = upper_bound, count

    return None


class LockWaitSampler:
    """Samples pg_stat_activity (wait_event_type = 'Lock') and pg_locks (not granted) about once a second."""

    def __init__(self) -> None:
        self.samples: list[tuple[float, int, int]] = []
        self._started = time.monotonic()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run_sampling, daemon=True)

    def start(self) -> None:
        self._started = time.monotonic()
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join()

    def get_max_waits(self) -> dict[str, int]:
        return {
            "max_lock_waits_pg_stat_activity": max((s[1] for s in self.samples), default=0),
            "max_not_granted_pg_locks": max((s[2] for s in self.samples), default=0),
            "lock_sample_count": len(self.samples),
        }

    def _run_sampling(self) -> None:
        while not self._stop.is_set():
            tick = time.monotonic()
            activity, not_granted = (int(x) for x in run_psql(LOCK_WAITS_SQL).split(","))
            self.samples.append((round(tick - self._started, 2), activity, not_granted))
            self._stop.wait(max(0.0, LOCK_SAMPLE_SECONDS - (time.monotonic() - tick)))


def run_task_series(record_ids: list[int], count: int = SERIES_TASKS, rate: float = SERIES_RATE) -> dict[str, Any]:
    """Lab 4 steps 3-4: `count` tasks at `rate`/s on the running workers until the queue is empty; returns D etc."""
    wait_for_idle_queue()
    pods = get_worker_pod_names()
    before = get_summed_samples(pods)
    started_at = datetime.now(timezone.utc)
    sampler = LockWaitSampler()
    sampler.start()
    try:
        records = run_task_loop(BASE_URL, record_ids, rate, count)
        wait_for_idle_queue()
    finally:
        sampler.stop()
    wall_s = (datetime.now(timezone.utc) - started_at).total_seconds()
    after = get_summed_samples(pods)

    task_summary = build_task_summary(records, rate)
    task_ids = task_summary["task_ids"]
    id_list = ",".join(str(i) for i in task_ids)
    statuses = dict(
        line.split("|")
        for line in run_psql(f"SELECT status, count(*) FROM tasks WHERE id IN ({id_list}) GROUP BY status").splitlines()
    )
    result_rows = int(run_psql(f"SELECT count(*) FROM task_results WHERE task_id IN ({id_list})"))
    dup_by_results = int(run_psql(
        f"SELECT count(*) FROM (SELECT task_id FROM task_results WHERE task_id IN ({id_list}) "
        "GROUP BY task_id HAVING count(*) > 1) d"
    ))
    done_counts = get_done_log_counts([get_worker_logs(pod, started_at) for pod in pods], set(task_ids))
    dup_by_logs = sum(1 for n in done_counts.values() if n > 1)
    n = len(task_ids)

    def get_delta(name: str, **labels: str) -> float:
        return get_sample(after, name, **labels) - get_sample(before, name, **labels)

    p99_claim = build_histogram_quantile(before, after, 0.99, "claim")
    claim_count = get_delta("worker_task_duration_seconds_count", step="claim")

    return {
        "workers": pods,
        "tasks": n,
        "not_created": task_summary["not_2xx"],
        "statuses": {k: int(v) for k, v in statuses.items()},
        "result_rows": result_rows,
        "dup_tasks_by_results": dup_by_results,
        "dup_tasks_by_logs": dup_by_logs,
        "D_by_results": dup_by_results / n if n else None,
        "D_by_logs": dup_by_logs / n if n else None,
        "done_log_lines": sum(done_counts.values()),
        "claims_task": get_delta("worker_claims_total", result="task"),
        "claims_empty": get_delta("worker_claims_total", result="empty"),
        "worker_done": get_delta("worker_tasks_total", result="done"),
        "worker_lost": get_delta("worker_tasks_total", result="lost"),
        "worker_failed": get_delta("worker_tasks_total", result="failed"),
        "p99_claim_ms": round(p99_claim * 1000, 2) if p99_claim is not None else None,
        "mean_claim_ms": round(get_delta("worker_task_duration_seconds_sum", step="claim") / max(claim_count, 1) * 1000, 3),
        **sampler.get_max_waits(),
        "lock_samples": sampler.samples,
        "wall_s": round(wall_s, 1),
    }


def build_id_filter(task_ids: list[int], column: str = "id") -> str:
    """SQL condition for the tasks of one run: their ids are contiguous (nothing else creates tasks meanwhile).

    A range instead of IN (...): thousands of ids would exceed the Windows command-line limit of kubectl exec.
    """
    return f"{column} BETWEEN {min(task_ids)} AND {max(task_ids)}"


def fill_queue(record_ids: list[int], count: int, rate: float = FILL_RATE) -> list[int]:
    """Creates `count` tasks (meant for a pool scaled to 0, so they all wait in the queue); returns their ids."""
    records = run_task_loop(BASE_URL, record_ids, rate, count)
    summary = build_task_summary(records, rate)

    assert summary["not_2xx"] == 0, {k: v for k, v in summary.items() if k != "task_ids"}

    return summary["task_ids"]


def get_drain_stats(task_ids: list[int], window_s: int = X_WINDOW_SECONDS) -> dict[str, Any]:
    """Lab 4 step 6: X over the `window_s` seconds before the queue emptied (= last claim), by DB timestamps."""
    ids = build_id_filter(task_ids)
    edges = run_psql(
        "SELECT extract(epoch FROM min(started_at)) || '|' || extract(epoch FROM max(started_at)) || '|' || "
        f"extract(epoch FROM max(finished_at)) FROM tasks WHERE {ids}"
    )
    first_started, t_empty, last_finished = (float(x) for x in edges.split("|"))
    per_second = [
        int(line) for line in run_psql(
            f"SELECT count(t.id) FROM generate_series(0, {window_s - 1}) s(i) "
            f"LEFT JOIN tasks t ON t.{ids} "
            f"AND extract(epoch FROM t.finished_at) >= {t_empty} - {window_s} + s.i "
            f"AND extract(epoch FROM t.finished_at) < {t_empty} - {window_s} + s.i + 1 "
            "GROUP BY s.i ORDER BY s.i"
        ).splitlines()
    ]
    statuses = dict(
        line.split("|")
        for line in run_psql(f"SELECT status, count(*) FROM tasks WHERE {ids} GROUP BY status").splitlines()
    )
    multi_results = int(run_psql(
        f"SELECT count(*) FROM (SELECT task_id FROM task_results WHERE {build_id_filter(task_ids, 'task_id')} "
        "GROUP BY task_id HAVING count(*) > 1) d"
    ))

    return {
        "tasks": len(task_ids),
        "statuses": {k: int(v) for k, v in statuses.items()},
        "tasks_with_more_than_one_result": multi_results,
        "first_started_unix": first_started,
        "t_empty_unix": t_empty,
        "last_finished_unix": last_finished,
        "drain_s": round(t_empty - first_started, 2),
        "window_s": window_s,
        "per_second_done": per_second,
        "X": sum(per_second) / window_s,
        "spread": statistics.stdev(per_second),
    }


def get_queue_window_stats(task_ids: list[int], start_unix: float, end_unix: float) -> dict[str, Any]:
    """Lab 4 step 7: λ and W_q for tasks created in [start, end), and the exact time-average of queued tasks there."""
    ids = build_id_filter(task_ids)
    s, e = start_unix, end_unix
    # Each task is queued over [created_at, started_at); its overlap with the window, summed, / window = mean L_q.
    row = run_psql(
        f"SELECT count(*) FILTER (WHERE c >= {s} AND c < {e}) || '|' || "
        f"coalesce(avg(st - c) FILTER (WHERE c >= {s} AND c < {e}), 0) || '|' || "
        f"coalesce(sum(greatest(0, least(coalesce(st, {e}), {e}) - greatest(c, {s}))), 0) / ({e} - {s}) "
        "FROM (SELECT extract(epoch FROM created_at) c, extract(epoch FROM started_at) st "
        f"FROM tasks WHERE {ids}) t"
    )
    created, wait_s, queued_avg = row.split("|")

    return {
        "created_in_window": int(created),
        "lambda": int(created) / (end_unix - start_unix),
        "W_q_s": float(wait_s),
        "L_q_db_time_average": float(queued_avg),
    }


def get_created_edges(task_ids: list[int]) -> tuple[float, float]:
    """(first, last) created_at of the tasks as unix time from the DB clock."""
    row = run_psql(
        "SELECT extract(epoch FROM min(created_at)) || '|' || extract(epoch FROM max(created_at)) "
        f"FROM tasks WHERE {build_id_filter(task_ids)}"
    )
    first, last = (float(x) for x in row.split("|"))

    return first, last


def get_queue_waits_by_order(task_ids: list[int], count: int) -> dict[str, float]:
    """Mean W_q of the first and the last `count` tasks by created_at (step 7 overload run)."""
    ids = build_id_filter(task_ids)
    row = run_psql(
        f"SELECT avg(w) FILTER (WHERE n <= {count}) || '|' || avg(w) FILTER (WHERE n > total - {count}) "
        "FROM (SELECT extract(epoch FROM started_at - created_at) w, "
        "ROW_NUMBER() OVER (ORDER BY created_at) n, count(*) OVER () total "
        f"FROM tasks WHERE {ids}) t"
    )
    first, last = (float(x) for x in row.split("|"))

    return {f"W_q_first_{count}_s": first, f"W_q_last_{count}_s": last}


def get_x_r() -> float:
    """X(R) measured in step 6 (results/lab4/series/w<R>.json); skips the test if step 6 has not run."""
    path = SERIES_DIR / f"w{MAX_WORKERS}.json"
    if not path.exists():
        pytest.skip(f"{path} is missing (pytest -m lab4_stage6)")

    return json.loads(path.read_text(encoding="utf-8"))["X"]


def run_tasks(record_ids: list[int], rate: float, seconds: float) -> dict[str, Any]:
    """Generator run of `seconds` at `rate` tasks/s; summary plus client-side failures by exception class."""
    errors: Counter = Counter()
    records = run_task_loop(BASE_URL, record_ids, rate, round(rate * seconds), errors=errors)

    return build_task_summary(records, rate) | {"client_errors": dict(errors)}


def check_service_answered(generated: dict[str, Any]) -> None:
    """No HTTP error from the service; client-side socket failures (status 0, no task created) only a small share."""
    http_errors = {code: n for code, n in generated["status_counts"].items() if code not in ("202", "0")}
    conn_errors = generated["status_counts"].get("0", 0)

    assert not http_errors, generated["status_counts"]
    assert conn_errors <= MAX_CONN_ERROR_SHARE * generated["sent"], generated["status_counts"]


def get_db_unix_time() -> float:
    return float(run_psql("SELECT extract(epoch FROM clock_timestamp())"))


def get_run_task_stats(task_ids: list[int]) -> dict[str, Any]:
    """Lab 4 steps 8-9: statuses, attempts distribution, result counts of one run's tasks."""
    ids = build_id_filter(task_ids)
    by_status_attempts = [
        line.split("|") for line in run_psql(
            f"SELECT status, attempts, count(*) FROM tasks WHERE {ids} GROUP BY status, attempts ORDER BY 1, 2"
        ).splitlines()
    ]
    statuses: Counter = Counter()
    attempts: Counter = Counter()
    for status, n_attempts, count in by_status_attempts:
        statuses[status] += int(count)
        attempts[int(n_attempts)] += int(count)
    multi_results, result_rows = (int(x) for x in run_psql(
        "SELECT count(*) FILTER (WHERE n > 1) || '|' || coalesce(sum(n), 0) FROM "
        f"(SELECT count(*) n FROM task_results WHERE {build_id_filter(task_ids, 'task_id')} GROUP BY task_id) r"
    ).split("|"))

    return {
        "tasks": len(task_ids),
        "statuses": dict(statuses),
        "attempts_distribution": {str(k): v for k, v in sorted(attempts.items())},
        "status_attempts": {f"{s}/{a}": int(c) for s, a, c in by_status_attempts},
        "tasks_with_attempts_gt_1": sum(v for k, v in attempts.items() if k > 1),
        "tasks_failed": statuses.get("failed", 0),
        "tasks_with_more_than_one_result": multi_results,
        "result_rows": result_rows,
    }


class PodExitWatcher:
    """Lab 4 step 8: `kubectl get pods -w` on the worker pods, keeping every container termination it sees.

    A pod deleted by a rollout is gone soon after its container exits; the watch stream still carries that update.
    """

    def __init__(self) -> None:
        self.exits: dict[tuple[str, str], dict[str, Any]] = {}
        self._since = datetime.now(timezone.utc) - timedelta(seconds=LOG_SINCE_MARGIN_SECONDS)
        self._proc: subprocess.Popen | None = None
        self._thread = threading.Thread(target=self._read_events, daemon=True)

    def start(self) -> None:
        self._proc = subprocess.Popen(
            ["kubectl", "get", "pods", "-n", NAMESPACE, "-l", "app=worker", "-w", "-o", "json"],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, encoding="utf-8", errors="replace",
        )
        self._thread.start()

    def stop(self) -> list[dict[str, Any]]:
        if self._proc is not None:
            self._proc.terminate()
        self._thread.join(FOLLOWER_STOP_SECONDS)

        return sorted(self.exits.values(), key=lambda e: (e["finished_at"], e["pod"]))

    def _read_events(self) -> None:
        buffer: list[str] = []
        for line in self._proc.stdout:
            buffer.append(line)
            # kubectl pretty-prints one object per event; its closing brace is the only one in column 0.
            if line.rstrip("\r\n") == "}":
                self._save_exits(json.loads("".join(buffer)))
                buffer = []

    def _save_exits(self, pod: dict[str, Any]) -> None:
        name = pod["metadata"]["name"]
        for status in pod.get("status", {}).get("containerStatuses", []):
            for state_key in ("state", "lastState"):
                terminated = status.get(state_key, {}).get("terminated")
                if not terminated or not terminated.get("finishedAt"):
                    continue
                finished = datetime.fromisoformat(terminated["finishedAt"].replace("Z", "+00:00"))
                if finished < self._since:
                    continue
                key = (name, terminated.get("containerID") or terminated["finishedAt"])
                self.exits[key] = {
                    "pod": name, "exit_code": terminated.get("exitCode"), "reason": terminated.get("reason"),
                    "finished_at": terminated["finishedAt"], "restart_count": status.get("restartCount"),
                }


class LogFollower:
    """`kubectl logs -f --tail=0` for each pod: keeps a stopping pod's last lines, which vanish with the pod."""

    def __init__(self, pods: list[str]) -> None:
        self.lines: dict[str, list[str]] = {pod: [] for pod in pods}
        self._procs: list[subprocess.Popen] = []
        self._threads: list[threading.Thread] = []

    def start(self) -> None:
        for pod in self.lines:
            proc = subprocess.Popen(
                ["kubectl", "logs", "-f", "--tail=0", "-n", NAMESPACE, pod, "-c", "worker"],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace",
            )
            thread = threading.Thread(target=self._read_lines, args=(pod, proc), daemon=True)
            thread.start()
            self._procs.append(proc)
            self._threads.append(thread)

    def stop(self) -> dict[str, list[str]]:
        """Waits for the streams to end on their own (the container exited); stops the ones still open."""
        deadline = time.monotonic() + FOLLOWER_STOP_SECONDS
        for proc in self._procs:
            try:
                proc.wait(max(0.1, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                proc.terminate()
        for thread in self._threads:
            thread.join(FOLLOWER_STOP_SECONDS)

        return self.lines

    def _read_lines(self, pod: str, proc: subprocess.Popen) -> None:
        for line in proc.stdout:
            self.lines[pod].append(line.rstrip())
