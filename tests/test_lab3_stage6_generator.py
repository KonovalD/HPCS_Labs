"""Lab 3, step 6: generator holds 8·R connections, replaces each after 100 requests; 30 s steps, last 20 s counted.

Short smoke run (warmup + 2 steps) on one web replica.
"""

import json

import pytest

from loadgen.generator import build_paths
from loadgen.stepped import WARMUP_SECONDS, save_run
from tests.conftest import get_seeded_ids
from tests.lab2_utils import wait_for_web_targets
from tests.lab3_utils import (
    CONNECTIONS, LAB3_DIR, REQUESTS_PER_CONNECTION, STEP_SECONDS, TRANSIENT_SECONDS, run_lab3_profile,
    scale_web_deployment,
)

pytestmark = pytest.mark.lab3_stage6

SMOKE_STEPS = 2
FIRST_STEP_RATE = 200
ACHIEVED_SHARE = 0.95


def test_connection_model_smoke() -> None:
    scale_web_deployment(1)
    wait_for_web_targets(1)
    paths = build_paths(get_seeded_ids())

    result = run_lab3_profile(paths, generator_limit=None, max_steps=SMOKE_STEPS)
    save_run(result, LAB3_DIR / "stage6_smoke.json")

    steps = result["steps"]
    sent = sum(row["send_rate"] for row in result["seconds"])
    opened = result["summary"]["connections"]["opened"]
    # Slot i opens ceil(n_i / 100) times, so sum lies in [max(40, sent/100), sent/100 + 40].
    expected_min = max(CONNECTIONS, sent // REQUESTS_PER_CONNECTION)
    expected_max = CONNECTIONS + sent // REQUESTS_PER_CONNECTION
    summary = {
        "steps": [{k: s[k] for k in ("step", "start_s", "window_start_s", "end_s", "target_rate", "achieved_mean")} for s in steps],
        "requests_sent": sent,
        "connections": result["summary"]["connections"],
        "opened_expected_range": [expected_min, expected_max],
    }
    print(f"\nstage 6 smoke: {json.dumps(summary, indent=2)}")

    assert [s["start_s"] for s in steps] == [WARMUP_SECONDS + k * STEP_SECONDS for k in range(SMOKE_STEPS)], steps
    assert all(s["end_s"] - s["window_start_s"] == STEP_SECONDS - TRANSIENT_SECONDS for s in steps), steps
    assert steps[0]["target_rate"] == FIRST_STEP_RATE and steps[0]["achieved_mean"] >= ACHIEVED_SHARE * FIRST_STEP_RATE
    assert expected_min <= opened <= expected_max, summary
