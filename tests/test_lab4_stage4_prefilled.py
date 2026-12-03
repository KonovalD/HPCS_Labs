"""Lab 4, step 4 (extra run): FOR UPDATE SKIP LOCKED vs FOR UPDATE with a pre-filled queue on R workers, T_poll = 1 ms.

The spec's series (300 tasks at 100/s) keeps the queue almost empty, so FOR UPDATE showed no blocking. Here the queue
gets PREFILLED_TASKS tasks in one INSERT while all R workers already poll, so they contend for the head of the queue
from the same moment. Lock waits are sampled every 10 ms from pg_locks inside the DB (pg_stat_activity is cached per
transaction, and the 1 s sampler of the series misses waits of a few ms).
"""

import json
import threading
from collections.abc import Iterator
from typing import Any

import pytest

from tests.conftest import get_seeded_ids, save_json
from tests.lab4_utils import (
    MAX_WORKERS, RESTORE_RESULTS_PK_SQL, build_histogram_quantile, build_id_filter, get_sample, get_summed_samples,
    get_worker_pod_names, reset_worker_env, run_psql, scale_worker_deployment, set_worker_env, wait_for_idle_queue,
)

pytestmark = pytest.mark.lab4_stage4_prefilled

FAST_POLL_INTERVAL_MS = "1"
PREFILLED_TASKS = 3000  # ~20 s of work for R workers; 300 would drain in ~2 s
SAMPLES_PER_CALL = 100
SAMPLE_INTERVAL_SECONDS = 0.01
# g.i in the subquery makes it correlated, so pg_locks is read again for every sample.
LOCK_SAMPLES_SQL = (
    "SELECT extract(epoch FROM clock_timestamp()) || '|' || "
    "(SELECT count(DISTINCT pid) FROM pg_locks WHERE NOT granted AND g.i > 0) "
    f"FROM generate_series(1, {SAMPLES_PER_CALL}) g(i), "
    f"LATERAL (SELECT pg_sleep({SAMPLE_INTERVAL_SECONDS}) WHERE g.i > 0) s"
)


@pytest.fixture(scope="module")
def prefilled_workers() -> Iterator[list[int]]:
    record_ids = get_seeded_ids()
    run_psql(RESTORE_RESULTS_PK_SQL)
    scale_worker_deployment(MAX_WORKERS)
    wait_for_idle_queue()
    try:
        yield record_ids
    finally:
        reset_worker_env()


class FastLockSampler:
    """Background psql calls of SAMPLES_PER_CALL samples each; keeps (DB unix time, backends waiting on a lock)."""

    def __init__(self) -> None:
        self.samples: list[tuple[float, int]] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run_sampling, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> list[tuple[float, int]]:
        self._stop.set()
        self._thread.join()

        return self.samples

    def _run_sampling(self) -> None:
        while not self._stop.is_set():
            for row in run_psql(LOCK_SAMPLES_SQL).splitlines():
                at, waiting = row.split("|")
                self.samples.append((float(at), int(waiting)))


def save_prefilled_tasks(record_ids: list[int], count: int) -> list[int]:
    """One INSERT, so the whole queue appears at once; returns [min id, max id] (ids are contiguous)."""
    id_array = ",".join(str(i) for i in record_ids)
    row = run_psql(
        f"WITH ins AS (INSERT INTO tasks (record_id, seed) SELECT (ARRAY[{id_array}])[1 + g % {len(record_ids)}], "
        f"1 + floor(random() * 2147483646)::bigint FROM generate_series(0, {count - 1}) g RETURNING id) "
        "SELECT min(id) || '|' || max(id) FROM ins"
    )

    return [int(x) for x in row.split("|")]


def get_prefilled_drain(task_ids: list[int]) -> dict[str, Any]:
    ids = build_id_filter(task_ids)
    first_started, last_started, last_finished, done, dups = run_psql(
        "SELECT extract(epoch FROM min(started_at)) || '|' || extract(epoch FROM max(started_at)) || '|' || "
        "extract(epoch FROM max(finished_at)) || '|' || count(*) FILTER (WHERE status = 'done') || '|' || "
        f"(SELECT count(*) FROM (SELECT task_id FROM task_results WHERE {build_id_filter(task_ids, 'task_id')} "
        f"GROUP BY task_id HAVING count(*) > 1) d) FROM tasks WHERE {ids}"
    ).split("|")
    drain_s = float(last_finished) - float(first_started)

    return {
        "first_started_unix": float(first_started),
        "last_started_unix": float(last_started),
        "drain_s": round(drain_s, 2),
        "done": int(done),
        "X": round(int(done) / drain_s, 1),
        "dup_tasks_by_results": int(dups),
    }


def run_prefilled_series(record_ids: list[int], mode: str) -> dict[str, Any]:
    set_worker_env(CLAIM_MODE=mode, STORE_MODE="idempotent", POLL_INTERVAL_MS=FAST_POLL_INTERVAL_MS)
    wait_for_idle_queue()
    pods = get_worker_pod_names()
    before = get_summed_samples(pods)
    sampler = FastLockSampler()
    sampler.start()
    try:
        task_ids = save_prefilled_tasks(record_ids, PREFILLED_TASKS)
        wait_for_idle_queue()
    finally:
        samples = sampler.stop()
    after = get_summed_samples(pods)
    drain = get_prefilled_drain(task_ids)
    # The queue is non-empty from the first claim to the last one: that is where contention can happen.
    in_drain = [w for at, w in samples if drain["first_started_unix"] <= at <= drain["last_started_unix"]]
    claims = get_sample(after, "worker_task_duration_seconds_count", step="claim") - get_sample(
        before, "worker_task_duration_seconds_count", step="claim")
    claim_sum = get_sample(after, "worker_task_duration_seconds_sum", step="claim") - get_sample(
        before, "worker_task_duration_seconds_sum", step="claim")
    p99_claim = build_histogram_quantile(before, after, 0.99, "claim")
    p50_claim = build_histogram_quantile(before, after, 0.5, "claim")

    return {
        "claim_mode": mode,
        "workers": len(pods),
        "tasks": PREFILLED_TASKS,
        **drain,
        "D_by_results": drain["dup_tasks_by_results"] / PREFILLED_TASKS,
        "p50_claim_ms": round(p50_claim * 1000, 2) if p50_claim is not None else None,
        "p99_claim_ms": round(p99_claim * 1000, 2) if p99_claim is not None else None,
        "mean_claim_ms": round(claim_sum / claims * 1000, 3) if claims else None,
        "claims_empty": get_sample(after, "worker_claims_total", result="empty")
        - get_sample(before, "worker_claims_total", result="empty"),
        "lock_samples_in_drain": len(in_drain),
        "max_lock_waiters": max(in_drain, default=0),
        "mean_lock_waiters": round(sum(in_drain) / len(in_drain), 3) if in_drain else None,
        "share_samples_with_waiters": round(sum(1 for w in in_drain if w > 0) / len(in_drain), 3) if in_drain else None,
    }


def test_prefilled_queue(prefilled_workers: list[int]) -> None:
    runs = {mode: run_prefilled_series(prefilled_workers, mode) for mode in ("skip_locked", "for_update")}
    comparison = {
        key: {mode: runs[mode][key] for mode in runs}
        for key in ("drain_s", "X", "D_by_results", "p50_claim_ms", "p99_claim_ms", "mean_claim_ms", "claims_empty",
                    "max_lock_waiters", "mean_lock_waiters", "share_samples_with_waiters")
    }
    save_json("lab4/stage4_prefilled.json", {"runs": runs, "comparison": comparison})
    print(f"\npre-filled queue, T_poll=1 ms: {json.dumps(comparison, indent=2)}")

    for run in runs.values():
        assert run["done"] == PREFILLED_TASKS, run
        assert run["dup_tasks_by_results"] == 0, run
