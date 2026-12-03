"""Lab 4, step 7: Little's law L_q = λ·W_q at 0.7·X(R) on R workers, then the overload run at 1.3·X(R).

X(R) comes from results/lab4/series/w5.json (step 6). Window bounds come from the DB clock, which Prometheus shares.
"""

import json
import time
from collections import Counter
from collections.abc import Iterator
from typing import Any

import pytest

from loadgen.prometheus_api import PrometheusClient
from loadgen.task_generator import build_task_summary, run_task_loop
from tests.conftest import BASE_URL, PROMETHEUS_URL, get_seeded_ids, save_json
from tests.lab3_utils import scale_web_deployment
from tests.lab4_utils import (
    MAX_WORKERS, SCRAPE_SETTLE_SECONDS, SERIES_DIR, WEB_REPLICAS, get_created_edges, get_queue_counts,
    get_queue_waits_by_order, get_queue_window_stats, reset_worker_env, scale_worker_deployment, wait_for_idle_queue,
)

pytestmark = pytest.mark.lab4_stage7

STEADY_SHARE = 0.7
STEADY_SECONDS = 180
STEADY_WINDOW_SECONDS = 120
OVERLOAD_SHARE = 1.3
OVERLOAD_SECONDS = 120
ORDER_SAMPLE = 100
GAUGE_STEP_SECONDS = 5
DRAIN_TIMEOUT_SECONDS = 900
# Every web pod reads the same DB count at its own moment; max() over pods biases the mean upward, avg() does not.
QUEUED_GAUGE = 'avg(tasks_queued{job="web"})'
# Windows-side socket failures of the load generator (the request never reached the app, no task was created).
MAX_CONN_ERROR_SHARE = 0.005


@pytest.fixture(scope="module")
def r_workers() -> Iterator[tuple[list[int], float]]:
    path = SERIES_DIR / f"w{MAX_WORKERS}.json"
    if not path.exists():
        pytest.skip(f"{path} is missing (pytest -m lab4_stage6)")
    x_r = json.loads(path.read_text(encoding="utf-8"))["X"]
    record_ids = get_seeded_ids()
    scale_web_deployment(WEB_REPLICAS)
    scale_worker_deployment(MAX_WORKERS)
    reset_worker_env()
    wait_for_idle_queue()
    yield record_ids, x_r
    scale_worker_deployment(1)


def run_tasks(record_ids: list[int], rate: float, seconds: int) -> dict[str, Any]:
    errors: Counter = Counter()
    records = run_task_loop(BASE_URL, record_ids, rate, round(rate * seconds), errors=errors)

    return build_task_summary(records, rate) | {"client_errors": dict(errors)}


def check_service_answered(generated: dict[str, Any]) -> None:
    """No HTTP error from the service; client-side socket failures (status 0, no task created) only a small share."""
    http_errors = {code: n for code, n in generated["status_counts"].items() if code not in ("202", "0")}
    conn_errors = generated["status_counts"].get("0", 0)

    assert not http_errors, generated["status_counts"]
    assert conn_errors <= MAX_CONN_ERROR_SHARE * generated["sent"], generated["status_counts"]


def get_gauge_mean(client: PrometheusClient, start_unix: float, end_unix: float) -> dict[str, Any]:
    rows = client.get_range(QUEUED_GAUGE, start_unix, end_unix, GAUGE_STEP_SECONDS)
    values = [float(v) for _, v in rows[0]["values"]] if rows else []

    return {"L_q_gauge": sum(values) / len(values) if values else None, "gauge_samples": len(values)}


def test_little_law_steady(r_workers: tuple[list[int], float]) -> None:
    record_ids, x_r = r_workers
    rate = STEADY_SHARE * x_r
    generated = run_tasks(record_ids, rate, STEADY_SECONDS)
    wait_for_idle_queue()
    time.sleep(SCRAPE_SETTLE_SECONDS)

    first_created, _ = get_created_edges(generated["task_ids"])
    window_start = first_created + STEADY_SECONDS - STEADY_WINDOW_SECONDS
    window_end = first_created + STEADY_SECONDS
    stats = get_queue_window_stats(generated["task_ids"], window_start, window_end)
    gauge = get_gauge_mean(PrometheusClient(PROMETHEUS_URL), window_start, window_end)
    little = stats["lambda"] * stats["W_q_s"]
    summary = {
        "X_R": x_r,
        "target_rate": round(rate, 2),
        "sent": generated["sent"],
        "not_2xx": generated["not_2xx"],
        "status_counts": generated["status_counts"],
        "client_errors": generated["client_errors"],
        "achieved_send_rate": generated["achieved_send_rate"],
        "window_s": STEADY_WINDOW_SECONDS,
        **stats,
        **gauge,
        "lambda_times_W_q": little,
        "discrepancy_vs_gauge_pct": abs(little - gauge["L_q_gauge"]) / gauge["L_q_gauge"] * 100
        if gauge["L_q_gauge"] else None,
        "discrepancy_vs_db_pct": abs(little - stats["L_q_db_time_average"]) / stats["L_q_db_time_average"] * 100
        if stats["L_q_db_time_average"] else None,
    }
    save_json("lab4/stage7_little_steady.json", summary)
    print(f"\nsteady 0.7*X(R): {json.dumps(summary, indent=2)}")

    check_service_answered(generated)
    assert stats["created_in_window"] > 0


def test_overload(r_workers: tuple[list[int], float]) -> None:
    record_ids, x_r = r_workers
    rate = OVERLOAD_SHARE * x_r
    generated = run_tasks(record_ids, rate, OVERLOAD_SECONDS)
    queue_at_end_db = get_queue_counts()
    time.sleep(SCRAPE_SETTLE_SECONDS)
    end_unix = get_created_edges(generated["task_ids"])[1]
    gauge_rows = PrometheusClient(PROMETHEUS_URL).get_instant(QUEUED_GAUGE, end_unix + SCRAPE_SETTLE_SECONDS)
    wait_for_idle_queue(DRAIN_TIMEOUT_SECONDS)
    summary = {
        "X_R": x_r,
        "target_rate": round(rate, 2),
        "sent": generated["sent"],
        "created": generated["created"],
        "not_2xx": generated["not_2xx"],
        "status_counts": generated["status_counts"],
        "client_errors": generated["client_errors"],
        "achieved_send_rate": generated["achieved_send_rate"],
        "queue_at_generator_end_db": queue_at_end_db["queued"],
        "running_at_generator_end_db": queue_at_end_db["running"],
        "queue_gauge_after_end": float(gauge_rows[0]["value"][1]) if gauge_rows else None,
        "expected_backlog": round((rate - x_r) * OVERLOAD_SECONDS),
        **get_queue_waits_by_order(generated["task_ids"], ORDER_SAMPLE),
    }
    save_json("lab4/stage7_overload.json", summary)
    print(f"\noverload 1.3*X(R): {json.dumps(summary, indent=2)}")

    check_service_answered(generated)
    assert summary["queue_at_generator_end_db"] > 0, summary
    assert summary[f"W_q_last_{ORDER_SAMPLE}_s"] > summary[f"W_q_first_{ORDER_SAMPLE}_s"], summary
