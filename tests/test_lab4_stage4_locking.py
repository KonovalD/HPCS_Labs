"""Lab 4, step 4: claim in one statement with FOR UPDATE SKIP LOCKED, then with FOR UPDATE only (T_poll = 1 ms, R workers)."""

import json
from collections.abc import Iterator

import pytest

from tests.conftest import get_seeded_ids, save_json
from tests.lab4_utils import (
    LAB4_DIR, MAX_WORKERS, RESTORE_RESULTS_PK_SQL, reset_worker_env, run_psql, run_task_series, scale_worker_deployment,
    set_worker_env,
)

pytestmark = pytest.mark.lab4_stage4

FAST_POLL_INTERVAL_MS = "1"


@pytest.fixture(scope="module")
def locking_workers() -> Iterator[list[int]]:
    record_ids = get_seeded_ids()
    run_psql(RESTORE_RESULTS_PK_SQL)
    scale_worker_deployment(MAX_WORKERS)
    try:
        yield record_ids
    finally:
        # Later steps run with SKIP LOCKED and the variant's T_poll.
        reset_worker_env()


def print_series(name: str, series: dict) -> None:
    short = {k: v for k, v in series.items() if k != "lock_samples"}
    print(f"\n{name}: {json.dumps(short, indent=2)}")


def test_skip_locked(locking_workers: list[int]) -> None:
    set_worker_env(CLAIM_MODE="skip_locked", STORE_MODE="idempotent", POLL_INTERVAL_MS=FAST_POLL_INTERVAL_MS)
    pk = run_psql("SELECT count(*) FROM pg_constraint WHERE conname = 'task_results_pkey'")
    series = run_task_series(locking_workers) | {"claim_mode": "skip_locked", "results_pk_present": pk == "1"}
    save_json("lab4/stage4_skip_locked.json", series)
    print_series("FOR UPDATE SKIP LOCKED, T_poll=1 ms", series)

    assert series["results_pk_present"] is True
    assert series["statuses"] == {"done": series["tasks"]}, series
    assert series["dup_tasks_by_results"] == 0 and series["dup_tasks_by_logs"] == 0, series
    assert series["result_rows"] == series["tasks"], series


def test_for_update_without_skip_locked(locking_workers: list[int]) -> None:
    set_worker_env(CLAIM_MODE="for_update", STORE_MODE="idempotent", POLL_INTERVAL_MS=FAST_POLL_INTERVAL_MS)
    series = run_task_series(locking_workers) | {"claim_mode": "for_update"}
    save_json("lab4/stage4_for_update.json", series)
    skip_locked_file = LAB4_DIR / "stage4_skip_locked.json"
    skip_locked = json.loads(skip_locked_file.read_text(encoding="utf-8")) if skip_locked_file.exists() else {}
    comparison = {
        key: {"skip_locked": skip_locked.get(key), "for_update": series[key]}
        for key in ("D_by_results", "D_by_logs", "p99_claim_ms", "mean_claim_ms", "claims_empty",
                    "max_lock_waits_pg_stat_activity", "max_not_granted_pg_locks", "wall_s")
    }
    save_json("lab4/stage4_comparison.json", comparison)
    print_series("FOR UPDATE (no SKIP LOCKED), T_poll=1 ms", series)
    print(f"\ncomparison: {json.dumps(comparison, indent=2)}")

    assert series["statuses"] == {"done": series["tasks"]}, series
    assert series["dup_tasks_by_results"] == 0, series
