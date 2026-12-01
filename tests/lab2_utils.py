"""Shared helpers for the lab 2 series (step 7) and its analysis (steps 8-11)."""

import json
import os
import subprocess
import time
import urllib.request
from pathlib import Path
from typing import Any

from tests.conftest import LAB2_DIR, PROMETHEUS_URL, run_compose

SERIES_INSTANCES = (1, 2, 3, 4)
GENERATOR_LIMIT_FILE = LAB2_DIR / "generator_limit.json"
COMPOSE_NAME_PREFIX = "surgery-queue-"
TARGETS_WAIT_SECONDS = 60


def run_docker(*args: str) -> str:
    result = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=60, check=True)

    return result.stdout.strip()


def get_web_cpu_limit() -> float:
    """CPU limit actually applied to the running web containers (HostConfig.NanoCpus)."""
    container_id = run_compose("ps", "-q", "web").stdout.split()[0]

    return int(run_docker("inspect", "--format", "{{.HostConfig.NanoCpus}}", container_id)) / 1e9


def get_docker_resources() -> dict[str, Any]:
    """CPU count and memory given to Docker (Docker Desktop VM or the Linux host)."""
    info = json.loads(run_docker("info", "--format", "{{json .}}"))

    return {"ncpu": info["NCPU"], "mem_total_gib": round(info["MemTotal"] / 2**30, 2), "os": info.get("OperatingSystem")}


def get_dataset_dir(web_cpus: float | None = None) -> Path:
    """results/lab2/cpus<limit>; the analysis takes the limit from WEB_CPUS (default 1.0, the variant value)."""
    cpus = web_cpus if web_cpus is not None else float(os.environ.get("WEB_CPUS", "1.0"))

    return LAB2_DIR / f"cpus{cpus:g}"


def wait_for_web_targets(count: int) -> list[dict[str, Any]]:
    """Waits until Prometheus has exactly `count` web targets, all UP, so the run is fully scraped."""
    started = time.perf_counter()
    targets: list[dict[str, Any]] = []
    while time.perf_counter() - started < TARGETS_WAIT_SECONDS:
        try:
            with urllib.request.urlopen(f"{PROMETHEUS_URL}/api/v1/targets?state=active", timeout=5) as response:
                data = json.loads(response.read())
            targets = [t for t in data["data"]["activeTargets"] if t["labels"].get("job") == "web"]
        except OSError:
            targets = []
        if len(targets) == count and all(t["health"] == "up" for t in targets):
            return targets
        time.sleep(1)

    raise TimeoutError(f"Prometheus did not see {count} web targets UP: {targets}")


def load_runs(dataset_dir: Path) -> dict[int, dict[str, Any]]:
    runs = {}
    for n in SERIES_INSTANCES:
        path = dataset_dir / f"n{n}.json"
        if path.exists():
            runs[n] = json.loads(path.read_text(encoding="utf-8"))

    return runs


def get_best_step(run: dict[str, Any]) -> dict[str, Any]:
    return next(s for s in run["steps"] if s["step"] == run["summary"]["at_step"])


def get_server_step(run: dict[str, Any], step_index: int) -> dict[str, Any]:
    return next(s for s in run["server_steps"] if s["step"] == step_index)
