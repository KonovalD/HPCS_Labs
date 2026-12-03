"""Lab 4, step 6: pool throughput X(W) for W = 1, 2, R with a pre-filled queue, over the 30 s before it empties.

Deviation from the spec (agreed): the queue holds ~45 s of work for each W instead of 400 tasks; with ~38 ms per task
400 tasks drain in 3-15 s and the "last 30 s before the queue empties" window would not exist.
"""

import json
import math
import time
from collections.abc import Iterator
from typing import Any

import pytest

from loadgen.k8s_metrics import get_counter_deltas
from loadgen.prometheus_api import PrometheusClient
from tests.conftest import PROMETHEUS_URL, get_seeded_ids, save_json
from tests.lab3_utils import scale_web_deployment
from tests.lab4_utils import (
    DRAIN_SECONDS, SCRAPE_SETTLE_SECONDS, SERIES_DIR, SERIES_WORKERS, SINGLE_WORKER_RATE, WEB_REPLICAS,
    X_WINDOW_SECONDS, fill_queue, get_drain_stats, get_worker_pod_names, reset_worker_env, scale_worker_deployment,
    wait_for_idle_queue,
)

pytestmark = pytest.mark.lab4_stage6

STEPS = ("claim", "fetch", "process", "store")
DB_POD = "db-0"


@pytest.fixture(scope="module")
def pool() -> Iterator[list[int]]:
    record_ids = get_seeded_ids()
    scale_web_deployment(WEB_REPLICAS)
    scale_worker_deployment(1)
    reset_worker_env()
    wait_for_idle_queue()
    yield record_ids
    scale_worker_deployment(1)


def get_scalar(client: PrometheusClient, query: str, at_unix: float) -> float | None:
    rows = client.get_instant(query, at_unix)
    if not rows:
        return None
    value = float(rows[0]["value"][1])

    return None if math.isnan(value) else value


def get_window_metrics(pods: list[str], t_empty: float) -> dict[str, Any]:
    """Prometheus data for the 30 s window ending when the queue emptied."""
    client = PrometheusClient(PROMETHEUS_URL)
    w = f"{X_WINDOW_SECONDS}s"
    pod_filter = f'job="worker",pod=~"{"|".join(pods)}"'
    p99_claim = get_scalar(
        client,
        f'histogram_quantile(0.99, sum by (le) (increase(worker_task_duration_seconds_bucket{{{pod_filter},step="claim"}}[{w}])))',
        t_empty,
    )
    step_mean_ms = {}
    for step in STEPS:
        total = get_scalar(client, f'sum(increase(worker_task_duration_seconds_sum{{{pod_filter},step="{step}"}}[{w}]))', t_empty)
        count = get_scalar(client, f'sum(increase(worker_task_duration_seconds_count{{{pod_filter},step="{step}"}}[{w}]))', t_empty)
        step_mean_ms[step] = round(total / count * 1000, 2) if total is not None and count else None
    commits = get_scalar(
        client,
        f"sum(increase(pg_stat_database_xact_commit[{w}])) + sum(increase(pg_stat_database_xact_rollback[{w}]))",
        t_empty,
    )
    window_start = t_empty - X_WINDOW_SECONDS
    db_cpu = get_counter_deltas(
        client, "container_cpu_usage_seconds_total", [DB_POD], window_start, t_empty, container="postgres",
    ).get(DB_POD)
    worker_cpu = get_counter_deltas(
        client, "container_cpu_usage_seconds_total", pods, window_start, t_empty, container="worker",
    )

    return {
        "p99_claim_ms": round(p99_claim * 1000, 2) if p99_claim is not None else None,
        "step_mean_ms": step_mean_ms,
        "db_tx_per_s": round(commits / X_WINDOW_SECONDS, 1) if commits is not None else None,
        "db_cpu_cores": round(db_cpu["delta"] / (db_cpu["t2"] - db_cpu["t1"]), 3) if db_cpu else None,
        "worker_cpu_cores": {
            pod: round(d["delta"] / (d["t2"] - d["t1"]), 3) for pod, d in worker_cpu.items() if d["t2"] > d["t1"]
        },
    }


@pytest.mark.parametrize("workers", SERIES_WORKERS)
def test_pool_throughput(pool: list[int], workers: int) -> None:
    count = math.ceil(workers * SINGLE_WORKER_RATE * DRAIN_SECONDS)
    scale_worker_deployment(0)
    task_ids = fill_queue(pool, count)
    scale_worker_deployment(workers)
    wait_for_idle_queue()
    time.sleep(SCRAPE_SETTLE_SECONDS)

    pods = get_worker_pod_names()
    drain = get_drain_stats(task_ids)
    run = {
        "W": workers,
        "web_replicas": WEB_REPLICAS,
        "queue_size": count,
        "worker_pods": pods,
        **drain,
        **get_window_metrics(pods, drain["t_empty_unix"]),
    }
    SERIES_DIR.mkdir(parents=True, exist_ok=True)
    save_json(f"lab4/series/w{workers}.json", run)
    print(f"\nW={workers}: {json.dumps({k: v for k, v in run.items() if k != 'per_second_done'}, indent=2)}")

    assert run["statuses"] == {"done": count}, run["statuses"]
    assert run["tasks_with_more_than_one_result"] == 0
    assert run["drain_s"] >= X_WINDOW_SECONDS, f"queue drained in {run['drain_s']} s: raise SINGLE_WORKER_RATE"
