"""Lab 4, step 5: lease + heartbeat + fencing token; one of 2 workers frozen with SIGSTOP for 2·L while it holds a task."""

import json
import threading
import time
from collections.abc import Iterator
from datetime import datetime, timezone

import pytest

from loadgen.task_generator import TaskRecord, build_task_summary, run_task_loop
from tests.conftest import BASE_URL, get_seeded_ids, save_json, send_http
from tests.lab2_utils import run_docker
from tests.lab3_utils import NAMESPACE, get_kubectl_json
from tests.lab4_utils import (
    LEASE_SECONDS, get_worker_logs, get_worker_pod_names, reset_worker_env, run_psql, scale_worker_deployment,
    wait_for_idle_queue,
)

pytestmark = pytest.mark.lab4_stage5

WORKERS = 2
TASKS = 100
TASK_RATE = 100
STOP_START_DELAY_SECONDS = 0.2
STOP_ATTEMPTS = 10
STOP_RETRY_PAUSE_SECONDS = 0.05
PAUSE_SECONDS = 2 * LEASE_SECONDS
AFTER_RESUME_SECONDS = 5


@pytest.fixture(scope="module")
def two_workers() -> Iterator[list[int]]:
    record_ids = get_seeded_ids()
    reset_worker_env()
    scale_worker_deployment(WORKERS)
    yield record_ids


def get_worker_host_pid(pod: str) -> tuple[str, str]:
    """(k3d node container, PID of the worker process in the node's PID namespace)."""
    pod_json = get_kubectl_json("get", "pod", pod, "-n", NAMESPACE)
    node = pod_json["spec"]["nodeName"]
    container_id = pod_json["status"]["containerStatuses"][0]["containerID"].removeprefix("containerd://")
    pid = run_docker("exec", node, "crictl", "inspect", "-o", "go-template", "--template", "{{.info.pid}}", container_id)

    return node, pid


def send_signal(node_pid: tuple[str, str], signal_name: str) -> None:
    # The spec's `kubectl exec ... -- kill -STOP 1` is a no-op here: the worker is PID 1 of the pod's PID namespace,
    # and the kernel drops SIGSTOP/SIGKILL sent to a namespace's init from inside it. From the k3d node (the parent
    # namespace) the same signal reaches the same process.
    node, pid = node_pid
    run_docker("exec", node, "kill", f"-{signal_name}", pid)


def get_held_task(pod: str) -> dict[str, str] | None:
    """The task the pod holds as running (committed claim), or None if it is between tasks or inside a claim.

    SKIP LOCKED drops a row the frozen worker has locked in an open transaction (store or heartbeat): such a row
    would block the other worker's lease expiry until the frozen one resumes, so that moment is retried.
    """
    row = run_psql(
        f"SELECT id, attempts, token, status, worker_id, lease_until FROM tasks "
        f"WHERE status = 'running' AND worker_id = '{pod}' ORDER BY started_at DESC LIMIT 1 FOR UPDATE SKIP LOCKED"
    )
    if not row:
        return None

    keys = ("id", "attempts", "token", "status", "worker_id", "lease_until")

    return dict(zip(keys, row.split("|")))


def check_is_stopped(node_pid: tuple[str, str]) -> bool:
    node, pid = node_pid

    return "T (stopped)" in run_docker("exec", node, "grep", "State", f"/proc/{pid}/status")


def freeze_worker_holding_task(pod: str, node_pid: tuple[str, str]) -> tuple[dict[str, str], datetime, int]:
    """SIGSTOPs the pod until a moment it holds a running task; returns that task, the stop time, attempts used."""
    for attempt in range(1, STOP_ATTEMPTS + 1):
        send_signal(node_pid, "STOP")
        stopped_at = datetime.now(timezone.utc)

        assert check_is_stopped(node_pid), f"{pod} did not stop on SIGSTOP"

        held = get_held_task(pod)
        if held is not None:
            return held, stopped_at, attempt
        send_signal(node_pid, "CONT")
        time.sleep(STOP_RETRY_PAUSE_SECONDS)

    pytest.fail(f"{pod} held no running task in {STOP_ATTEMPTS} SIGSTOP attempts")


def test_frozen_worker_loses_task(two_workers: list[int]) -> None:
    wait_for_idle_queue()
    frozen_pod, other_pod = get_worker_pod_names()
    node_pid = get_worker_host_pid(frozen_pod)
    started_at = datetime.now(timezone.utc)
    records: list[TaskRecord] = []
    generator = threading.Thread(
        target=lambda: records.extend(run_task_loop(BASE_URL, two_workers, TASK_RATE, TASKS)), daemon=True,
    )
    generator.start()
    time.sleep(STOP_START_DELAY_SECONDS)

    held, stopped_at, stop_attempts = freeze_worker_holding_task(frozen_pod, node_pid)
    task_id = int(held["id"])
    try:
        time.sleep(PAUSE_SECONDS)
        during_pause = send_http("GET", f"/tasks/{task_id}")[1]
    finally:
        send_signal(node_pid, "CONT")
    resumed_at = datetime.now(timezone.utc)
    time.sleep(AFTER_RESUME_SECONDS)
    generator.join()
    wait_for_idle_queue()

    final = send_http("GET", f"/tasks/{task_id}")[1]
    result_rows = int(run_psql(f"SELECT count(*) FROM task_results WHERE task_id = {task_id}"))
    frozen_lines = [line for line in get_worker_logs(frozen_pod, stopped_at).splitlines() if f"Task {task_id} " in line]
    other_lines = [line for line in get_worker_logs(other_pod, stopped_at).splitlines() if f"Task {task_id} " in line]
    series_ids = build_task_summary(records, TASK_RATE)["task_ids"]
    id_list = ",".join(str(i) for i in series_ids)
    series_statuses = run_psql(f"SELECT status || ':' || count(*) FROM tasks WHERE id IN ({id_list}) GROUP BY status")
    series_multi_results = int(run_psql(
        f"SELECT count(*) FROM (SELECT task_id FROM task_results WHERE task_id IN ({id_list}) "
        "GROUP BY task_id HAVING count(*) > 1) d"
    ))
    summary = {
        "lease_s": LEASE_SECONDS,
        "pause_s": PAUSE_SECONDS,
        "frozen_pod": frozen_pod,
        "other_pod": other_pod,
        "sigstop_attempts": stop_attempts,
        "stopped_at": stopped_at.isoformat(),
        "resumed_at": resumed_at.isoformat(),
        "task_id": task_id,
        "before": {"attempts": int(held["attempts"]), "token": int(held["token"]), "worker_id": held["worker_id"],
                   "lease_until": held["lease_until"]},
        "at_end_of_pause": {k: during_pause[k] for k in ("status", "attempts", "token", "worker_id")},
        "after": {"status": final["status"], "attempts": final["attempts"], "token": final["token"],
                  "finished_by": final["result"]["worker_id"] if final["result"] else None,
                  "result_token": final["result"]["token"] if final["result"] else None},
        "task_results_rows": result_rows,
        "frozen_worker_log": frozen_lines,
        "other_worker_log": other_lines,
        "series": {"tasks": len(series_ids), "statuses": series_statuses.splitlines(),
                   "tasks_with_more_than_one_result": series_multi_results},
        "started_at": started_at.isoformat(),
    }
    save_json("lab4/stage5_lease.json", summary)
    print(f"\nlease: {json.dumps(summary, indent=2)}")

    assert summary["after"]["status"] == "done", summary
    assert summary["after"]["finished_by"] == other_pod, summary
    assert summary["after"]["attempts"] == summary["before"]["attempts"] + 1, summary
    assert summary["after"]["token"] == summary["before"]["token"] + 1, summary
    assert result_rows == 1, summary
    assert any("0 rows" in line for line in frozen_lines), summary
    assert series_multi_results == 0, summary
