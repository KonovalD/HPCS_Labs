"""Runs one load level (3 repeats, median) — shared by stage 5 and stage 6 tests."""

from typing import Any

from loadgen.generator import build_paths, run_open_loop
from loadgen.stats import get_median_summary, get_run_summary
from tests.conftest import (
    BASE_URL, LOAD_DURATION_SECONDS, LOAD_REPEATS, LOAD_WARMUP_SECONDS, save_raw_records, save_summary,
)


def run_load_level(ids: list[int], instances: int, rate: int) -> dict[str, Any]:
    paths = build_paths(ids)
    runs = []
    for repeat in range(1, LOAD_REPEATS + 1):
        records = run_open_loop(BASE_URL, paths, rate, LOAD_DURATION_SECONDS, LOAD_WARMUP_SECONDS)
        save_raw_records(f"n{instances}_rate{rate}_run{repeat}.json", records)
        runs.append(get_run_summary(records, rate, LOAD_WARMUP_SECONDS, LOAD_DURATION_SECONDS))

    median = get_median_summary(runs)
    save_summary(f"n{instances}", str(rate), {"median": median, "runs": runs})

    print(f"\nN={instances} rate={rate}: {median}")

    return median
