"""Lab 2, step 4: Prometheus discovers every web replica via dns_sd_configs; with --scale web=4 all four are UP."""

import json
import time
import urllib.request

import pytest

from tests.conftest import PROMETHEUS_URL, save_json, scale_web

pytestmark = pytest.mark.lab2_stage4

EXPECTED_INSTANCES = 4
TARGETS_WAIT_SECONDS = 60


def get_web_targets() -> list[dict]:
    with urllib.request.urlopen(f"{PROMETHEUS_URL}/api/v1/targets?state=active", timeout=5) as response:
        data = json.loads(response.read())

    return [t for t in data["data"]["activeTargets"] if t["labels"].get("job") == "web"]


@pytest.fixture(scope="module")
def four_instances() -> None:
    scale_web(EXPECTED_INSTANCES)
    yield
    scale_web(1)


def test_all_web_targets_up(four_instances: None) -> None:
    targets: list[dict] = []
    started = time.perf_counter()
    while time.perf_counter() - started < TARGETS_WAIT_SECONDS:
        try:
            targets = get_web_targets()
        except OSError:
            targets = []
        if len(targets) == EXPECTED_INSTANCES and all(t["health"] == "up" for t in targets):
            break
        time.sleep(1)

    summary = [{"instance": t["labels"]["instance"], "health": t["health"], "last_error": t["lastError"]} for t in targets]
    save_json("lab2_stage4_targets.json", {"waited_s": round(time.perf_counter() - started, 1), "targets": summary})

    print(f"\nweb targets: {summary}")

    assert len(targets) == EXPECTED_INSTANCES, summary

    assert all(t["health"] == "up" for t in targets), summary
