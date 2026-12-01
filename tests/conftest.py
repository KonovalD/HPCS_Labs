"""Shared helpers: the tests drive the real stack via `docker compose` and HTTP through the balancer."""

import http.client
import json
import os
import subprocess
import time
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import pytest

ROOT = Path(__file__).resolve().parent.parent
RESULTS_DIR = ROOT / "results"
RAW_DIR = RESULTS_DIR / "raw"
SUMMARY_FILE = RESULTS_DIR / "summary.json"
BASE_URL = os.environ.get("LOADGEN_BASE_URL", f"http://127.0.0.1:{os.environ.get('LB_PORT', '8080')}")
PROMETHEUS_URL = os.environ.get("PROMETHEUS_URL", f"http://127.0.0.1:{os.environ.get('PROMETHEUS_PORT', '9090')}")
LAB2_DIR = RESULTS_DIR / "lab2"

SEED_COUNT = 100
LOAD_RATES = (10, 100, 500)
LOAD_REPEATS = 3
LOAD_DURATION_SECONDS = 30
LOAD_WARMUP_SECONDS = 10
HEALTHZ_WAIT_SECONDS = 120


def run_compose(*args: str, check: bool = True, timeout: float = 600) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        ["docker", "compose", *args],
        cwd=ROOT, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout,
    )
    if check and result.returncode != 0:
        raise RuntimeError(f"docker compose {' '.join(args)} failed:\n{result.stdout}\n{result.stderr}")

    return result


def send_http(method: str, path: str, body: Any = None, timeout: float = 5) -> tuple[int, Any]:
    parsed = urlsplit(BASE_URL)
    conn = http.client.HTTPConnection(parsed.hostname, parsed.port or 80, timeout=timeout)
    try:
        payload = json.dumps(body) if body is not None else None
        headers = {"Content-Type": "application/json"} if payload is not None else {}
        conn.request(method, path, body=payload, headers=headers)
        response = conn.getresponse()
        raw = response.read()

        return response.status, (json.loads(raw) if raw else None)
    finally:
        conn.close()


def wait_until_healthy(timeout_s: float = HEALTHZ_WAIT_SECONDS) -> float:
    """Polls /healthz until 200; returns seconds waited."""
    started = time.perf_counter()
    while time.perf_counter() - started < timeout_s:
        try:
            if send_http("GET", "/healthz", timeout=1)[0] == 200:
                return time.perf_counter() - started
        # ValueError: nginx answers with an HTML 502 page while its cached web IPs are stale after a rescale.
        except (OSError, ValueError):
            pass
        time.sleep(0.05)

    raise TimeoutError(f"/healthz not 200 within {timeout_s}s")


def scale_web(count: int) -> None:
    run_compose("up", "-d", "--scale", f"web={count}", "--wait")
    # Lab 2 step 4: the balancer is restarted after every change of the instance count to pick up new addresses.
    run_compose("restart", "lb")
    wait_until_healthy()


def build_entry(priority: int = 3, **overrides: Any) -> dict[str, Any]:
    entry = {
        "patient_code": "P-000001",
        "procedure_type": "Холецистектомія",
        "priority": priority,
        "queued_on": "2026-11-01",
        "expected_on": "2026-12-15",
        "status": "waiting",
    }

    return entry | overrides


def get_seeded_ids(count: int = SEED_COUNT) -> list[int]:
    """Returns ids of `count` records, creating the missing ones."""
    status, page = send_http("GET", f"/surgery-queue?limit={count}")

    assert status == 200, page

    ids = [item["id"] for item in page["items"]]
    for i in range(len(ids), count):
        status, created = send_http("POST", "/surgery-queue", build_entry(priority=i % 5 + 1, patient_code=f"P-{i:06d}"))

        assert status == 201, created

        ids.append(created["id"])

    return ids


def save_json(name: str, data: Any) -> Path:
    path = RESULTS_DIR / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")

    return path


def save_summary(section: str, key: str, data: Any) -> None:
    summary = json.loads(SUMMARY_FILE.read_text(encoding="utf-8")) if SUMMARY_FILE.exists() else {}
    summary.setdefault(section, {})[key] = data
    save_json(SUMMARY_FILE.name, summary)


def get_summary() -> dict[str, Any]:
    return json.loads(SUMMARY_FILE.read_text(encoding="utf-8")) if SUMMARY_FILE.exists() else {}


def save_raw_records(name: str, records: list[tuple[float, float, float, int]]) -> None:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    (RAW_DIR / name).write_text(json.dumps(records), encoding="utf-8")


@pytest.fixture(scope="module")
def one_instance() -> list[int]:
    scale_web(1)

    return get_seeded_ids()


@pytest.fixture(scope="module")
def two_instances() -> list[int]:
    scale_web(2)
    yield get_seeded_ids()
    scale_web(1)
