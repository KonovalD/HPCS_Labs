"""Lab 4, step 8: graceful SIGTERM. `kubectl rollout restart deployment/worker` under 0.7·X(R) on R workers.

test_shutdown_returns_long_task covers the other branch: a task longer than the shutdown deadline goes back to the queue.
"""

import json
import re
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest

from tests.conftest import get_seeded_ids, save_json, send_http
from tests.lab3_utils import NAMESPACE, ROLLOUT_TIMEOUT_SECONDS, run_kubectl, scale_web_deployment
from tests.lab4_utils import (
    MAX_WORKERS, WEB_REPLICAS, LogFollower, PodExitWatcher, check_service_answered, get_run_task_stats,
    get_worker_pod_names, get_x_r, reset_worker_env, run_psql, run_tasks, scale_worker_deployment, set_worker_env,
    wait_for_idle_queue, wait_for_worker_pods,
)

pytestmark = pytest.mark.lab4_stage8

STEADY_SHARE = 0.7
RUN_SECONDS = 90
RESTART_AFTER_SECONDS = 30
# ~11 ms per pass on one worker (stage 2): ~45 s per task, longer than WORKER_SHUTDOWN_SECONDS (25 s).
LONG_TASK_PASSES = 4000
LONG_TASK_WAIT_SECONDS = 240
TASK_POLL_SECONDS = 0.5
SHUTDOWN_LOG_PATTERN = re.compile(r"SIGTERM|after the signal|returned to the queue|exiting with code")
RETURNED_LOG_PATTERN = re.compile(r"Task (\d+) token=\d+: unfinished .* returned to the queue")
FINISHED_AFTER_LOG_PATTERN = re.compile(r"Task (\d+) token=\d+: finished after SIGTERM")


@pytest.fixture(scope="module")
def r_workers() -> Iterator[tuple[list[int], float]]:
    x_r = get_x_r()
    record_ids = get_seeded_ids()
    scale_web_deployment(WEB_REPLICAS)
    scale_worker_deployment(MAX_WORKERS)
    reset_worker_env()
    wait_for_idle_queue()
    yield record_ids, x_r
    reset_worker_env()
    scale_worker_deployment(1)


def restart_worker_rollout(replicas: int) -> None:
    run_kubectl("rollout", "restart", "deployment/worker", "-n", NAMESPACE)
    run_kubectl(
        "rollout", "status", "deployment/worker", "-n", NAMESPACE, f"--timeout={ROLLOUT_TIMEOUT_SECONDS}s",
        timeout=ROLLOUT_TIMEOUT_SECONDS + 10,
    )
    wait_for_worker_pods(replicas)


def build_shutdown_report(old_pods: list[str], logs: dict[str, list[str]], exits: list[dict[str, Any]]) -> dict[str, Any]:
    old_exits = [e for e in exits if e["pod"] in old_pods]
    joined = [line for pod in old_pods for line in logs[pod]]

    return {
        "old_pods": old_pods,
        "old_pod_exits": old_exits,
        "exit_codes": sorted({e["exit_code"] for e in old_exits}),
        "returned_to_queue_on_stop": len([line for line in joined if RETURNED_LOG_PATTERN.search(line)]),
        "finished_after_sigterm": len([line for line in joined if FINISHED_AFTER_LOG_PATTERN.search(line)]),
        "shutdown_log_lines": {pod: [line for line in logs[pod] if SHUTDOWN_LOG_PATTERN.search(line)] for pod in old_pods},
    }


def test_rollout_restart(r_workers: tuple[list[int], float]) -> None:
    record_ids, x_r = r_workers
    rate = STEADY_SHARE * x_r
    old_pods = get_worker_pod_names()
    watcher = PodExitWatcher()
    followers = LogFollower(old_pods)
    watcher.start()
    followers.start()
    with ThreadPoolExecutor(max_workers=1) as pool:
        load = pool.submit(run_tasks, record_ids, rate, RUN_SECONDS)
        time.sleep(RESTART_AFTER_SECONDS)
        restart_started = time.monotonic()
        restart_worker_rollout(MAX_WORKERS)
        rollout_s = time.monotonic() - restart_started
        generated = load.result()
    wait_for_idle_queue()
    logs = followers.stop()
    exits = watcher.stop()

    summary = {
        "X_R": x_r,
        "target_rate": round(rate, 2),
        "sent": generated["sent"],
        "status_counts": generated["status_counts"],
        "client_errors": generated["client_errors"],
        "rollout_s": round(rollout_s, 1),
        **build_shutdown_report(old_pods, logs, exits),
        "new_pods": get_worker_pod_names(),
        **get_run_task_stats(generated["task_ids"]),
    }
    save_json("lab4/stage8_shutdown.json", summary)
    print(f"\nrollout restart under 0.7*X(R): {json.dumps(summary, indent=2)}")

    check_service_answered(generated)
    assert len({e["pod"] for e in summary["old_pod_exits"]}) == len(old_pods), summary["old_pod_exits"]
    assert summary["exit_codes"] == [0], summary["old_pod_exits"]
    assert summary["statuses"] == {"done": len(generated["task_ids"])}, summary["statuses"]
    assert summary["tasks_with_more_than_one_result"] == 0


def get_task_row(task_id: int) -> dict[str, str]:
    status, attempts, token, worker_id = run_psql(
        f"SELECT status || '|' || attempts || '|' || token || '|' || coalesce(worker_id, '') FROM tasks WHERE id = {task_id}"
    ).split("|")

    return {"status": status, "attempts": attempts, "token": token, "worker_id": worker_id}


def wait_for_task_status(task_id: int, statuses: tuple[str, ...], timeout_s: float) -> dict[str, str]:
    deadline = time.monotonic() + timeout_s
    while (row := get_task_row(task_id))["status"] not in statuses:
        assert time.monotonic() < deadline, f"task {task_id} still {row} after {timeout_s} s"
        time.sleep(TASK_POLL_SECONDS)

    return row


def test_shutdown_returns_long_task(r_workers: tuple[list[int], float]) -> None:
    record_ids, _ = r_workers
    scale_worker_deployment(1)
    set_worker_env(PROCESS_PASSES=str(LONG_TASK_PASSES))
    code, task = send_http("POST", f"/surgery-queue/{record_ids[0]}/tasks")

    assert code == 202, task

    before = wait_for_task_status(task["id"], ("running",), LONG_TASK_WAIT_SECONDS)
    old_pod = before["worker_id"]
    watcher = PodExitWatcher()
    followers = LogFollower([old_pod])
    watcher.start()
    followers.start()
    restart_worker_rollout(1)
    logs = followers.stop()
    exits = watcher.stop()
    after = wait_for_task_status(task["id"], ("done", "failed"), LONG_TASK_WAIT_SECONDS)
    results = int(run_psql(f"SELECT count(*) FROM task_results WHERE task_id = {task['id']}"))

    summary = {
        "task_id": task["id"],
        "passes": LONG_TASK_PASSES,
        "before_restart": before,
        "after": after,
        "result_rows": results,
        **build_shutdown_report([old_pod], logs, exits),
    }
    save_json("lab4/stage8_long_task.json", summary)
    print(f"\nlong task over the shutdown deadline: {json.dumps(summary, indent=2)}")

    assert summary["exit_codes"] == [0], summary["old_pod_exits"]
    assert summary["returned_to_queue_on_stop"] == 1, summary["shutdown_log_lines"]
    assert after["status"] == "done" and after["worker_id"] != old_pod, after
    assert int(after["attempts"]) == 2 and results == 1, (after, results)
