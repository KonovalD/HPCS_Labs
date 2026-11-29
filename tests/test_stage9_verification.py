"""Stage 9: full CRUD cycle, persistence after down/up, empty after down -v, startup time and image size.

Runs last: it recreates the database volume.
"""

import statistics
import subprocess
import time
from typing import Any

import pytest

from tests.conftest import ROOT, build_entry, run_compose, save_json, save_summary, send_http, wait_until_healthy

pytestmark = pytest.mark.stage9

STARTUP_REPEATS = 3
IMAGE_NAME = "surgery-queue-web:latest"

crud_log: list[dict[str, Any]] = []


def send_logged(method: str, path: str, body: Any = None) -> tuple[int, Any]:
    status, response = send_http(method, path, body)
    crud_log.append({"request": f"{method} {path}", "body": body, "status": status, "response": response})

    return status, response


@pytest.fixture(scope="module", autouse=True)
def running_stack() -> None:
    run_compose("up", "-d", "--scale", "web=1", "--wait")
    wait_until_healthy()


def test_crud_cycle() -> None:
    status, created = send_logged("POST", "/surgery-queue", build_entry(priority=4, patient_code="P-CRUD-1"))

    assert status == 201 and isinstance(created["id"], int)

    entry_id = created["id"]

    status, page = send_logged("GET", "/surgery-queue?priority=4&limit=100")

    assert status == 200 and entry_id in [item["id"] for item in page["items"]]

    status, fetched = send_logged("GET", f"/surgery-queue/{entry_id}")

    assert status == 200 and fetched == created

    replacement = build_entry(priority=1, patient_code="P-CRUD-1", status="scheduled", expected_on="2026-12-01")
    status, replaced = send_logged("PUT", f"/surgery-queue/{entry_id}", replacement)

    assert status == 200 and replaced == replacement | {"id": entry_id}

    assert send_logged("DELETE", f"/surgery-queue/{entry_id}")[0] == 204

    assert send_logged("DELETE", f"/surgery-queue/{entry_id}")[0] == 404

    assert send_logged("GET", f"/surgery-queue/{entry_id}")[0] == 404

    assert send_logged("POST", "/surgery-queue", build_entry(priority=6))[0] == 400

    assert send_logged("POST", "/surgery-queue", build_entry(queued_on="2026-12-20"))[0] == 400

    assert send_logged("POST", "/surgery-queue", build_entry() | {"id": 1})[0] == 400

    assert send_logged("PUT", "/surgery-queue/999999999", build_entry())[0] == 404

    save_json("stage9_crud_log.json", crud_log)


def test_persistence_after_down_up() -> None:
    status, created = send_http("POST", "/surgery-queue", build_entry(patient_code="P-PERSIST"))

    assert status == 201

    run_compose("down")
    run_compose("up", "-d", "--wait")
    wait_until_healthy()
    status, fetched = send_http("GET", f"/surgery-queue/{created['id']}")
    save_json("stage9_persistence.json", {"created": created, "after_down_up_status": status, "after_down_up": fetched})

    assert status == 200 and fetched == created


def test_empty_after_down_v() -> None:
    run_compose("down", "-v")
    run_compose("up", "-d", "--wait")
    wait_until_healthy()
    status, page = send_http("GET", "/surgery-queue")
    save_json("stage9_after_down_v.json", {"status": status, "page": page})

    assert status == 200 and page["total"] == 0


def test_startup_time_and_image_size() -> None:
    timings = []
    for _ in range(STARTUP_REPEATS):
        run_compose("down", "-v")
        started = time.perf_counter()
        up = subprocess.Popen(["docker", "compose", "up", "-d"], cwd=ROOT,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        wait_until_healthy()
        timings.append(time.perf_counter() - started)
        up.wait(timeout=120)

    size_bytes = int(subprocess.run(
        ["docker", "image", "inspect", IMAGE_NAME, "--format", "{{.Size}}"], capture_output=True, text=True, check=True,
    ).stdout.strip())
    result = {"startup_seconds": timings, "startup_median_seconds": statistics.median(timings),
              "image_size_bytes": size_bytes, "image_size_mb": size_bytes / 1024 / 1024}
    save_summary("stage9", "startup_and_image", result)

    print(f"\n{result}")

    assert result["startup_median_seconds"] > 0
