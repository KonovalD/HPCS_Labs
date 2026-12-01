"""Lab 2, step 3: `docker stop` of one of two web instances under load exits with 0 and loses no requests."""

import subprocess
import threading
import time

import pytest

from loadgen.generator import START_DELAY_SECONDS, build_paths, run_open_loop
from tests.conftest import BASE_URL, run_compose, save_json

pytestmark = pytest.mark.lab2_stage3

LOAD_RATE = 200
LOAD_PROCESSES = 4
LOAD_TOTAL_SECONDS = 30
STOP_AFTER_SECONDS = 15
STOP_WINDOW_HALF_SECONDS = 5


def run_docker(*args: str) -> str:
    result = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=120, check=True)

    return result.stdout.strip()


def test_graceful_stop_under_load(two_instances: list[int]) -> None:
    container_ids = run_compose("ps", "-q", "web").stdout.split()

    assert len(container_ids) == 2, container_ids

    victim = container_ids[0]
    records: list = []

    def run_load() -> None:
        # warmup_s=0: the whole run is recorded, the window around the stop is cut below.
        records.extend(run_open_loop(BASE_URL, build_paths(two_instances), LOAD_RATE, LOAD_TOTAL_SECONDS, 0, LOAD_PROCESSES))

    # Same formula as run_open_loop uses for its start moment; records are relative to it.
    start_at = time.time() + START_DELAY_SECONDS + 0.1 * LOAD_PROCESSES
    load = threading.Thread(target=run_load)
    load.start()

    time.sleep(max(0.0, start_at + STOP_AFTER_SECONDS - time.time()))
    stop_at = time.time() - start_at
    run_docker("stop", victim)
    stopped_after = time.time() - start_at - stop_at
    load.join()

    exit_code = int(run_docker("inspect", "--format", "{{.State.ExitCode}}", victim))
    window = [r for r in records if abs(r[0] - stop_at) <= STOP_WINDOW_HALF_SECONDS]
    failed = [r for r in window if not 200 <= r[3] < 300]
    failed_total = sum(1 for r in records if not 200 <= r[3] < 300)
    result = {
        "container": victim,
        "exit_code": exit_code,
        "stop_at_s": round(stop_at, 3),
        "docker_stop_duration_s": round(stopped_after, 3),
        "window_s": [round(stop_at - STOP_WINDOW_HALF_SECONDS, 3), round(stop_at + STOP_WINDOW_HALF_SECONDS, 3)],
        "window_requests": len(window),
        "window_failed": len(failed),
        "window_failed_statuses": sorted({r[3] for r in failed}),
        "run_requests": len(records),
        "run_failed": failed_total,
    }
    save_json("lab2_stage3_graceful_stop.json", result)

    print(f"\ngraceful stop: {result}")

    assert exit_code == 0

    assert window, "no requests recorded around the stop"

    assert not failed, f"non-2xx / timeouts / connection errors around the stop: {result}"
