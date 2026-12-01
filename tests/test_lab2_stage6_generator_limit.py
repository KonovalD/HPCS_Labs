"""Lab 2, step 6: generator limit G, a stepped run against nginx /noop (never reaches web) without a G stop.

If the profile reaches MAX_STEPS without saturating, G is a lower bound: the generator is at least that fast.
That is enough for step 7, which only checks X(N) >= 0.9 G.
"""

import pytest

from loadgen.stepped import STOP_MAX_STEPS, STOP_SATURATED, run_stepped_profile, save_run
from tests.conftest import BASE_URL, LAB2_DIR, save_json

pytestmark = pytest.mark.lab2_stage6


def test_generator_limit() -> None:
    result = run_stepped_profile(BASE_URL, ["/noop"], generator_limit=None)
    save_run(result, LAB2_DIR / "noop_run.json")
    summary = result["summary"]
    limit = {
        "G": summary["throughput"],
        "spread": summary["spread"],
        "at_step": summary["at_step"],
        "at_target_rate": summary["at_target_rate"],
        "stop_reason": summary["stop_reason"],
        "processes": summary["processes"],
        "lower_bound": summary["stop_reason"] == STOP_MAX_STEPS,
    }
    save_json("lab2/generator_limit.json", limit)

    print(f"\ngenerator limit: {limit}")
    for step in result["steps"]:
        print(step)

    assert summary["stop_reason"] in (STOP_SATURATED, STOP_MAX_STEPS)

    assert limit["G"] > 0
