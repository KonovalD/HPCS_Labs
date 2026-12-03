"""Lab 4, step 10 (variant 11, Д6): DELETE /tasks/{id} cancels a queued task at once and flags a running one.

Workers run PROCESS_PASSES passes per task (~11 ms each) and check the flag after every pass, so a task stays running
for seconds. Each round creates 2·R tasks: R get claimed, R wait in the queue. The queued ones are cancelled first, then,
after a random pause, the running ones. Latency is finished_at − cancel_requested_at, both on the DB clock.
"""

import json
import random
import time
from collections.abc import Iterator
from typing import Any

import pytest

from tests.conftest import get_seeded_ids, save_json, send_http
from tests.lab3_utils import scale_web_deployment
from tests.lab4_utils import (
    MAX_WORKERS, WEB_REPLICAS, build_id_filter, reset_worker_env, run_psql, scale_worker_deployment, set_worker_env,
    wait_for_idle_queue,
)

pytestmark = pytest.mark.lab4_stage10

CANCEL_PASSES = 300
ROUNDS = 4  # 4 rounds × R = 20 running tasks cancelled
TASKS_PER_ROUND = 2 * MAX_WORKERS
PAUSE_RANGE_SECONDS = (0.3, 1.5)
STATUS_WAIT_SECONDS = 60
STATUS_POLL_SECONDS = 0.2
RANDOM_SEED = 11
TERMINAL = ("done", "failed", "cancelled")


@pytest.fixture(scope="module")
def slow_workers() -> Iterator[list[int]]:
    record_ids = get_seeded_ids()
    scale_web_deployment(WEB_REPLICAS)
    scale_worker_deployment(MAX_WORKERS)
    reset_worker_env()
    wait_for_idle_queue()
    set_worker_env(PROCESS_PASSES=str(CANCEL_PASSES))
    yield record_ids
    reset_worker_env()
    scale_worker_deployment(1)


def get_statuses(task_ids: list[int]) -> dict[int, str]:
    rows = run_psql(f"SELECT id || '|' || status FROM tasks WHERE {build_id_filter(task_ids)}").splitlines()

    return {int(i): s for i, s in (r.split("|") for r in rows)}


def wait_for_statuses(task_ids: list[int], check: Any, timeout_s: float = STATUS_WAIT_SECONDS) -> dict[int, str]:
    deadline = time.monotonic() + timeout_s
    while not check(statuses := get_statuses(task_ids)):
        assert time.monotonic() < deadline, f"statuses not reached after {timeout_s} s: {statuses}"
        time.sleep(STATUS_POLL_SECONDS)

    return statuses


def send_cancel(task_id: int) -> dict[str, Any]:
    code, body = send_http("DELETE", f"/tasks/{task_id}")

    assert code == 200, (task_id, code, body)

    return body


def get_cancel_rows(task_ids: list[int]) -> list[dict[str, Any]]:
    rows = run_psql(
        "SELECT t.id || '|' || t.status || '|' || t.attempts || '|' || "
        "coalesce(extract(epoch FROM t.finished_at - t.cancel_requested_at)::text, '') || '|' || "
        "(SELECT count(*) FROM task_results r WHERE r.task_id = t.id) "
        f"FROM tasks t WHERE t.{build_id_filter(task_ids)} ORDER BY t.id"
    ).splitlines()

    return [
        {"id": int(i), "status": s, "attempts": int(a), "latency_s": float(lat) if lat else None, "results": int(r)}
        for i, s, a, lat, r in (row.split("|") for row in rows)
    ]


def get_quantile(values: list[float], q: float) -> float:
    ordered = sorted(values)
    position = q * (len(ordered) - 1)
    low = int(position)
    high = min(low + 1, len(ordered) - 1)

    return ordered[low] + (ordered[high] - ordered[low]) * (position - low)


def test_cancel_tasks(slow_workers: list[int]) -> None:
    record_ids = slow_workers
    rng = random.Random(RANDOM_SEED)
    running_ids: list[int] = []
    queued_ids: list[int] = []
    for _ in range(ROUNDS):
        created = []
        for _ in range(TASKS_PER_ROUND):
            code, task = send_http("POST", f"/surgery-queue/{rng.choice(record_ids)}/tasks")

            assert code == 202, task

            created.append(task["id"])
        statuses = wait_for_statuses(created, lambda s: list(s.values()).count("running") == MAX_WORKERS)
        round_running = [i for i, s in statuses.items() if s == "running"]
        round_queued = [i for i, s in statuses.items() if s == "queued"]
        for task_id in round_queued:
            assert send_cancel(task_id)["status"] == "cancelled", task_id
        time.sleep(rng.uniform(*PAUSE_RANGE_SECONDS))
        for task_id in round_running:
            body = send_cancel(task_id)

            assert body["status"] == "running" and body["cancel_requested_at"], body

        wait_for_statuses(created, lambda s: all(v in TERMINAL for v in s.values()))
        running_ids += round_running
        queued_ids += round_queued

    rows = {r["id"]: r for r in get_cancel_rows(running_ids + queued_ids)}
    running_rows = [rows[i] for i in running_ids]
    queued_rows = [rows[i] for i in queued_ids]
    latencies_ms = [r["latency_s"] * 1000 for r in running_rows if r["status"] == "cancelled"]
    repeat_code, _ = send_http("DELETE", f"/tasks/{running_ids[0]}")
    missing_code, _ = send_http("DELETE", f"/tasks/{max(rows) + 10**9}")

    summary = {
        "passes_per_task": CANCEL_PASSES,
        "running_cancelled": len(running_rows),
        "running_statuses": {s: sum(r["status"] == s for r in running_rows) for s in TERMINAL},
        "running_result_rows": sum(r["results"] for r in running_rows),
        "cancel_latency_ms_p50": round(get_quantile(latencies_ms, 0.5), 1) if latencies_ms else None,
        "cancel_latency_ms_p99": round(get_quantile(latencies_ms, 0.99), 1) if latencies_ms else None,
        "cancel_latency_ms_max": round(max(latencies_ms), 1) if latencies_ms else None,
        "cancel_latencies_ms": [round(x, 1) for x in latencies_ms],
        "queued_cancelled": len(queued_rows),
        "queued_statuses": {s: sum(r["status"] == s for r in queued_rows) for s in TERMINAL},
        "queued_max_attempts": max(r["attempts"] for r in queued_rows),
        "queued_result_rows": sum(r["results"] for r in queued_rows),
        "repeat_cancel_http": repeat_code,
        "missing_task_cancel_http": missing_code,
        "rows": list(rows.values()),
    }
    save_json("lab4/stage10_cancel.json", summary)
    print(f"\nД6 cancel: {json.dumps({k: v for k, v in summary.items() if k != 'rows'}, indent=2, ensure_ascii=True)}")

    assert all(r["status"] == "cancelled" and r["results"] == 0 for r in running_rows), running_rows
    assert all(r["status"] == "cancelled" and r["attempts"] == 0 and r["results"] == 0 for r in queued_rows), queued_rows
    assert repeat_code == 409 and missing_code == 404
