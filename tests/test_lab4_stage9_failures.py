"""Lab 4, step 9: FAIL_RATE = 0.15 on R workers at 0.7·X(R) for 300 s, scenario Ф2 (variant 11) in the middle.

Ф2: pg_terminate_backend of one worker's DB sessions while that worker is in the processing step. The statement picks
a worker with a running task claimed more than FETCH_MARGIN_MS ago (past the fetch) whose sessions are all idle (not
in claim, store or a cancel check), so the kill lands during processing; the worker log shows what came next.
After the run FAIL_RATE goes back to 0 to drain the backlog; statistics are taken at the run end and after the drain.
"""

import json
import re
import subprocess
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any

import pytest

from loadgen.prometheus_api import PrometheusClient
from tests.conftest import PROMETHEUS_URL, get_seeded_ids, save_json
from tests.lab3_utils import NAMESPACE, get_pods, scale_web_deployment
from tests.lab4_utils import (
    MAX_WORKERS, PLOTS_DIR, SCRAPE_SETTLE_SECONDS, WEB_REPLICAS, build_id_filter, check_service_answered,
    get_db_unix_time, get_run_task_stats, get_x_r, reset_worker_env, run_psql, run_tasks, scale_worker_deployment,
    set_worker_env, wait_for_idle_queue,
)

matplotlib = pytest.importorskip("matplotlib")
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

pytestmark = pytest.mark.lab4_stage9

FAIL_RATE = 0.15
STEADY_SHARE = 0.7
RUN_SECONDS = 300
F2_AFTER_SECONDS = RUN_SECONDS / 2
F2_TIMEOUT_SECONDS = 90
FETCH_MARGIN_MS = 15
F2_LOG_DELAY_SECONDS = 5
F2_LOG_BEFORE_SECONDS = 2
F2_LOG_AFTER_SECONDS = 15
DRAIN_TIMEOUT_SECONDS = 1800
GAUGE_STEP_SECONDS = 5
LOG_TIME_FORMAT = "%Y-%m-%d %H:%M:%S.%f"
LOG_TIME_LENGTH = 23
F2_SQL = """
WITH w(pod, ip) AS (VALUES {values}),
target AS (
    SELECT t.id, t.worker_id, w.ip FROM tasks t JOIN w ON w.pod = t.worker_id
    WHERE t.status = 'running' AND t.started_at < now() - interval '{margin_ms} milliseconds'
      AND NOT EXISTS (SELECT 1 FROM pg_stat_activity a WHERE a.client_addr = w.ip::inet AND a.state <> 'idle')
    ORDER BY t.started_at DESC LIMIT 1
)
SELECT target.id || '|' || target.worker_id || '|' || count(*) FILTER (WHERE pg_terminate_backend(a.pid)) || '|'
       || extract(epoch FROM clock_timestamp())
FROM target JOIN pg_stat_activity a ON a.client_addr = target.ip::inet
GROUP BY target.id, target.worker_id
"""


@pytest.fixture(scope="module")
def failing_workers() -> Iterator[tuple[list[int], float]]:
    x_r = get_x_r()
    record_ids = get_seeded_ids()
    scale_web_deployment(WEB_REPLICAS)
    scale_worker_deployment(MAX_WORKERS)
    reset_worker_env()
    wait_for_idle_queue()
    set_worker_env(FAIL_RATE=str(FAIL_RATE))
    yield record_ids, x_r
    reset_worker_env()
    scale_worker_deployment(1)


def get_restart_counts() -> dict[str, int]:
    return {
        p["metadata"]["name"]: sum(c.get("restartCount", 0) for c in p["status"].get("containerStatuses", []))
        for p in get_pods("worker")
    }


def run_f2_scenario() -> dict[str, Any]:
    """Retries the single-statement kill until a worker is caught in processing; returns task, worker, kill time."""
    values = ", ".join(f"('{p['metadata']['name']}', '{p['status']['podIP']}')" for p in get_pods("worker"))
    sql = F2_SQL.format(values=values, margin_ms=FETCH_MARGIN_MS)
    deadline = time.monotonic() + F2_TIMEOUT_SECONDS
    tries = 0
    while time.monotonic() < deadline:
        tries += 1
        row = run_psql(sql)
        if row:
            task_id, worker, terminated, killed_at = row.split("|")
            return {"task_id": int(task_id), "worker": worker, "terminated_sessions": int(terminated),
                    "killed_unix": float(killed_at), "tries": tries}

    pytest.fail(f"Ф2: no worker caught in processing within {F2_TIMEOUT_SECONDS} s ({tries} tries)")


def get_log_time(line: str) -> float | None:
    try:
        return datetime.strptime(line[:LOG_TIME_LENGTH], LOG_TIME_FORMAT).replace(tzinfo=timezone.utc).timestamp()
    except ValueError:
        return None


def get_f2_log_lines(pod: str, task_id: int, killed_unix: float) -> list[str]:
    """Worker log lines around the kill: reconnects, this task, any error; the container may have restarted since."""
    since = datetime.fromtimestamp(killed_unix - F2_LOG_BEFORE_SECONDS, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    text = ""
    for extra in (["--previous"], []):
        result = subprocess.run(
            ["kubectl", "logs", "-n", NAMESPACE, pod, "-c", "worker", f"--since-time={since}", *extra],
            capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=60,
        )
        text += result.stdout if result.returncode == 0 else ""
    pattern = re.compile(rf"DB connection|Task {task_id} |failed|error|Worker started", re.IGNORECASE)
    lines = []
    for line in text.splitlines():
        at = get_log_time(line)
        if at is not None and killed_unix - F2_LOG_BEFORE_SECONDS <= at <= killed_unix + F2_LOG_AFTER_SECONDS \
                and pattern.search(line):
            lines.append(line)

    return lines


def get_task_fate(task_id: int) -> dict[str, Any]:
    status, attempts, token, worker_id = run_psql(
        f"SELECT status || '|' || attempts || '|' || token || '|' || coalesce(worker_id, '') FROM tasks WHERE id = {task_id}"
    ).split("|")
    results = run_psql(f"SELECT count(*) || '|' || coalesce(max(worker_id), '') FROM task_results WHERE task_id = {task_id}")
    result_rows, result_worker = results.split("|")

    return {"status": status, "attempts": int(attempts), "token": int(token), "worker_id": worker_id,
            "result_rows": int(result_rows), "result_worker": result_worker}


def get_done_per_second(task_ids: list[int], start_unix: float, seconds: int) -> list[int]:
    return [
        int(line) for line in run_psql(
            f"SELECT count(t.id) FROM generate_series(0, {seconds - 1}) s(i) "
            f"LEFT JOIN tasks t ON t.{build_id_filter(task_ids)} AND t.status = 'done' "
            f"AND extract(epoch FROM t.finished_at) >= {start_unix} + s.i "
            f"AND extract(epoch FROM t.finished_at) < {start_unix} + s.i + 1 "
            "GROUP BY s.i ORDER BY s.i"
        ).splitlines()
    ]


def get_claim_failure_estimate(stats: dict[str, Any]) -> dict[str, Any]:
    """f from claims: every claim that is neither a finished done nor still running ended in a crash (or Ф2 error)."""
    claims = sum(int(k) * v for k, v in stats["attempts_distribution"].items())
    running = stats["statuses"].get("running", 0)
    resolved = claims - running
    crashed = resolved - stats["statuses"].get("done", 0)
    terminal = stats["statuses"].get("done", 0) + stats["statuses"].get("failed", 0)
    terminal_retried = sum(
        v for k, v in stats["status_attempts"].items() if k.split("/")[0] in ("done", "failed") and int(k.split("/")[1]) > 1
    )

    return {
        "claims": claims,
        "crashed_claims": crashed,
        "f_estimate_from_claims": crashed / resolved if resolved else None,
        "terminal_tasks": terminal,
        "share_attempts_gt_1_of_terminal": terminal_retried / terminal if terminal else None,
        "share_failed_of_terminal": stats["statuses"].get("failed", 0) / terminal if terminal else None,
        "expected_share_attempts_gt_1": FAIL_RATE,
        "expected_share_failed": FAIL_RATE ** 3,
    }


def get_gauge_series(start_unix: float, end_unix: float) -> dict[str, list[tuple[float, float]]]:
    client = PrometheusClient(PROMETHEUS_URL)
    series = {}
    for name in ("tasks_queued", "tasks_running"):
        # Every web pod exports the same DB count; avg() over pods is that count.
        rows = client.get_range(f'avg({name}{{job="web"}})', start_unix, end_unix, GAUGE_STEP_SECONDS)
        series[name] = [(float(t) - start_unix, float(v)) for t, v in rows[0]["values"]] if rows else []

    return series


def save_failures_plot(gauges: dict[str, list[tuple[float, float]]], done_per_second: list[int], f2_at_s: float) -> str:
    fig, axes = plt.subplots(3, 1, figsize=(10, 9), sharex=True)
    for ax, name, color in ((axes[0], "tasks_queued", "tab:blue"), (axes[1], "tasks_running", "tab:orange")):
        points = gauges[name]
        ax.plot([p[0] for p in points], [p[1] for p in points], color=color)
        ax.set_ylabel(name)
    axes[2].plot(range(len(done_per_second)), done_per_second, color="tab:green", linewidth=0.8)
    axes[2].set_ylabel("завершено задач/с")
    axes[2].set_xlabel("час від початку прогону, с")
    for ax in axes:
        ax.axvline(f2_at_s, color="red", linestyle="--", label="Ф2: pg_terminate_backend")
        ax.grid(alpha=0.3)
    axes[0].legend(fontsize=8)
    fig.suptitle(f"FAIL_RATE = {FAIL_RATE}, R = {MAX_WORKERS} воркерів, 0,7·X(R), {RUN_SECONDS} с")
    path = PLOTS_DIR / "stage9_failures.png"
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=130, bbox_inches="tight")
    plt.close(fig)

    return str(path)


def test_failures_with_f2(failing_workers: tuple[list[int], float]) -> None:
    record_ids, x_r = failing_workers
    rate = STEADY_SHARE * x_r
    restarts_before = get_restart_counts()
    run_start = get_db_unix_time()
    with ThreadPoolExecutor(max_workers=1) as pool:
        load = pool.submit(run_tasks, record_ids, rate, RUN_SECONDS)
        time.sleep(F2_AFTER_SECONDS)
        f2 = run_f2_scenario()
        time.sleep(F2_LOG_DELAY_SECONDS)
        f2["log_lines"] = get_f2_log_lines(f2["worker"], f2["task_id"], f2["killed_unix"])
        f2["task_right_after"] = get_task_fate(f2["task_id"])
        generated = load.result()
    run_end = get_db_unix_time()
    task_ids = generated["task_ids"]
    restarts_after = get_restart_counts()
    at_run_end = get_run_task_stats(task_ids)
    done_per_second = get_done_per_second(task_ids, run_start, round(run_end - run_start))
    time.sleep(SCRAPE_SETTLE_SECONDS)
    gauges = get_gauge_series(run_start, run_end)

    reset_worker_env()
    wait_for_idle_queue(DRAIN_TIMEOUT_SECONDS)
    after_drain = get_run_task_stats(task_ids)
    f2["task_final"] = get_task_fate(f2["task_id"])
    plot = save_failures_plot(gauges, done_per_second, f2["killed_unix"] - run_start)

    summary = {
        "fail_rate": FAIL_RATE,
        "X_R": x_r,
        "target_rate": round(rate, 2),
        "sent": generated["sent"],
        "status_counts": generated["status_counts"],
        "client_errors": generated["client_errors"],
        "run_s": round(run_end - run_start, 1),
        "worker_restarts": {pod: restarts_after.get(pod, 0) - restarts_before.get(pod, 0) for pod in restarts_after},
        "worker_restarts_total": sum(restarts_after.values()) - sum(restarts_before.values()),
        "X_run": sum(done_per_second) / len(done_per_second),
        "X_run_vs_X_R": sum(done_per_second) / len(done_per_second) / x_r,
        "backlog_at_run_end": at_run_end["statuses"].get("queued", 0),
        "at_run_end": at_run_end | get_claim_failure_estimate(at_run_end),
        "after_drain_with_fail_rate_0": after_drain | get_claim_failure_estimate(after_drain),
        "f2": f2,
        "plot": plot,
        "gauges": gauges,
        "done_per_second": done_per_second,
    }
    save_json("lab4/stage9_failures.json", summary)
    printable = {k: v for k, v in summary.items() if k not in ("gauges", "done_per_second")}
    print(f"\nFAIL_RATE={FAIL_RATE} + Ф2: {json.dumps(printable, indent=2, ensure_ascii=True)}")

    check_service_answered(generated)
    assert after_drain["tasks_with_more_than_one_result"] == 0
    assert f2["task_final"]["result_rows"] <= 1, f2["task_final"]
    assert f2["task_final"]["status"] in ("done", "failed"), f2["task_final"]
