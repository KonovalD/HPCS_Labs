"""Stage 7: speedup + Karp-Flatt, Little's law, open vs closed loop (uses stage 5/6 results)."""

import math
from typing import Any

import pytest

from loadgen.generator import build_paths, run_closed_loop
from loadgen.stats import get_run_summary
from tests.conftest import (
    BASE_URL, LOAD_DURATION_SECONDS, LOAD_RATES, LOAD_WARMUP_SECONDS, get_summary, save_raw_records, save_summary,
)

pytestmark = pytest.mark.stage7

LITTLE_RATE = 100
LITTLE_MAX_GAP = 0.10
HOLD_RATIO = 0.95


def get_series(instances: int) -> dict[str, Any]:
    series = get_summary().get(f"n{instances}")
    if not series or any(str(rate) not in series for rate in LOAD_RATES):
        pytest.skip(f"stage {5 if instances == 1 else 6} results for N={instances} are missing")

    return {int(rate): level["median"] for rate, level in series.items()}


def get_saturation_rate(series: dict[int, Any]) -> int | None:
    return next((rate for rate in sorted(series) if series[rate]["achieved_rate"] < HOLD_RATIO * rate), None)


def test_speedup_karp_flatt() -> None:
    one, two = get_series(1), get_series(2)
    result = {}
    for rate in LOAD_RATES:
        speedup = two[rate]["achieved_rate"] / one[rate]["achieved_rate"]
        karp_flatt = (1 / speedup - 0.5) / 0.5
        result[str(rate)] = {
            "x1": one[rate]["achieved_rate"], "x2": two[rate]["achieved_rate"], "S": speedup, "e": karp_flatt,
        }

        assert math.isfinite(speedup) and math.isfinite(karp_flatt)

    result["saturation_rate_n1"] = get_saturation_rate(one)
    result["saturation_rate_n2"] = get_saturation_rate(two)
    save_summary("stage7", "speedup", result)

    print(f"\nspeedup: {result}")


def test_little_law() -> None:
    level = get_series(1)[LITTLE_RATE]
    arrival_rate = level["send_rate"]
    time_in_system = level["mean_time_in_system_s"]
    predicted = arrival_rate * time_in_system
    measured = level["in_flight_avg"]
    gap = abs(predicted - measured) / measured
    save_summary("stage7", "little", {
        "lambda": arrival_rate, "W_s": time_in_system, "lambda_x_W": predicted, "L_measured": measured, "gap": gap,
    })

    print(f"\nLittle: lambda={arrival_rate:.2f} W={time_in_system:.5f} lambdaW={predicted:.4f} L={measured:.4f}")

    assert gap <= LITTLE_MAX_GAP


def test_closed_loop_comparison(one_instance: list[int]) -> None:
    series = get_series(1)
    saturation_rate = get_saturation_rate(series)
    rate = saturation_rate or max(LOAD_RATES)
    open_level = series[rate]
    concurrency = max(1, round(open_level["in_flight_avg"]))
    records = run_closed_loop(BASE_URL, build_paths(one_instance), concurrency, LOAD_DURATION_SECONDS, LOAD_WARMUP_SECONDS)
    save_raw_records(f"n1_closed_c{concurrency}.json", records)
    closed = get_run_summary(records, None, LOAD_WARMUP_SECONDS, LOAD_DURATION_SECONDS)
    result = {
        "rate": rate, "saturated": saturation_rate is not None, "concurrency": concurrency,
        "open": {"achieved_rate": open_level["achieved_rate"], "p95_ms": open_level["p95_ms"]},
        "closed": {"achieved_rate": closed["achieved_rate"], "p95_ms": closed["p95_ms"]},
        "closed_full": closed,
    }
    save_summary("stage7", "closed_loop", result)

    print(f"\nclosed loop: {result}")

    if saturation_rate is not None:
        assert closed["p95_ms"] <= open_level["p95_ms"]
