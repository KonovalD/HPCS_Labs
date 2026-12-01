"""Lab 2, step 5: smoke run of the stepped profile (warmup + 2 steps) on one instance."""

import pytest

from loadgen.generator import build_paths
from loadgen.stepped import run_stepped_profile, save_run
from tests.conftest import BASE_URL, LAB2_DIR

pytestmark = pytest.mark.lab2_stage5

SMOKE_STEPS = 2
SEND_RATE_TOLERANCE = 0.05
SECOND_FIELDS = {
    "t", "target_rate", "send_rate", "achieved_rate", "ok", "non_2xx", "timeouts", "conn_errors",
    "p50_ms", "p95_ms", "p99_ms",
}


def test_stepped_profile_smoke(one_instance: list[int]) -> None:
    result = run_stepped_profile(BASE_URL, build_paths(one_instance), max_steps=SMOKE_STEPS)
    save_run(result, LAB2_DIR / "stage5_smoke.json")
    steps = result["steps"]

    print(f"\nsummary: {result['summary']}")
    for step in steps:
        print(step)

    assert SECOND_FIELDS <= set(result["seconds"][0])

    assert [s["target_rate"] for s in steps] == [200, 400]

    for step in steps:
        assert abs(step["send_rate_mean"] - step["target_rate"]) <= SEND_RATE_TOLERANCE * step["target_rate"], step

    assert steps[0]["achieved_mean"] >= 0.95 * steps[0]["target_rate"], steps[0]

    assert steps[0]["p99_ms"] is not None and steps[0]["p99_ms"] > 0
