"""Lab 4, step 3: naive claim (SELECT, then a separate UPDATE) on R workers; duplicate share D for T_poll = 100 and 1 ms."""

import json
from collections.abc import Iterator

import pytest

from tests.conftest import get_seeded_ids, save_json
from tests.lab4_utils import (
    DROP_RESULTS_PK_SQL, MAX_WORKERS, POLL_INTERVAL_MS, RESTORE_RESULTS_PK_SQL, reset_worker_env, run_psql,
    run_task_series, scale_worker_deployment, set_worker_env,
)

pytestmark = pytest.mark.lab4_stage3

FAST_POLL_INTERVAL_MS = 1


@pytest.fixture(scope="module")
def naive_workers() -> Iterator[list[int]]:
    """R naive workers writing results with a plain INSERT into task_results without its primary key."""
    record_ids = get_seeded_ids()
    scale_worker_deployment(MAX_WORKERS)
    run_psql(DROP_RESULTS_PK_SQL)
    try:
        yield record_ids
    finally:
        reset_worker_env()
        run_psql(RESTORE_RESULTS_PK_SQL)


def print_series(name: str, series: dict) -> None:
    short = {k: v for k, v in series.items() if k != "lock_samples"}
    print(f"\n{name}: {json.dumps(short, indent=2)}")


@pytest.mark.parametrize("poll_ms", [POLL_INTERVAL_MS, FAST_POLL_INTERVAL_MS])
def test_naive_claim(naive_workers: list[int], poll_ms: int) -> None:
    set_worker_env(CLAIM_MODE="naive", STORE_MODE="naive", POLL_INTERVAL_MS=str(poll_ms))
    pk = run_psql("SELECT count(*) FROM pg_constraint WHERE conname = 'task_results_pkey'")
    series = run_task_series(naive_workers) | {"poll_ms": poll_ms, "results_pk_present": pk == "1"}
    save_json(f"lab4/stage3_naive_poll_{poll_ms}ms.json", series)
    print_series(f"naive, T_poll={poll_ms} ms", series)

    assert series["results_pk_present"] is False
    assert series["not_created"] == 0, series
    assert series["statuses"] == {"done": series["tasks"]}, series
    # Both views count the same executions: every duplicate execution leaves a row and a log line.
    assert series["result_rows"] == series["done_log_lines"], series
    assert series["dup_tasks_by_results"] == series["dup_tasks_by_logs"], series
