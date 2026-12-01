"""Background `docker stats --no-stream` sampler for the containers of one Compose project (lab 2, step 11)."""

import json
import re
import subprocess
import threading
import time
from typing import Any

SAMPLE_INTERVAL_SECONDS = 5.0
DOCKER_TIMEOUT_SECONDS = 30
_UNITS = {"b": 1 / 2**20, "kib": 1 / 1024, "kb": 1 / 1024, "mib": 1, "mb": 1, "gib": 1024, "gb": 1024}


def get_mib(text: str) -> float:
    match = re.match(r"\s*([\d.]+)\s*([a-zA-Z]+)", text)
    if not match:
        return 0.0

    return float(match.group(1)) * _UNITS.get(match.group(2).lower(), 0.0)


def get_docker_stats(name_prefix: str) -> list[dict[str, Any]]:
    """One snapshot: CPU % (100 = one core) and memory MiB per container whose name starts with name_prefix."""
    result = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{json .}}"],
        capture_output=True, text=True, timeout=DOCKER_TIMEOUT_SECONDS, check=True,
    )
    rows = []
    for line in result.stdout.splitlines():
        if not line.strip():
            continue
        item = json.loads(line)
        if not item["Name"].startswith(name_prefix):
            continue
        usage, _, limit = item["MemUsage"].partition("/")
        rows.append({
            "name": item["Name"],
            "cpu_percent": float(item["CPUPerc"].rstrip("%") or 0),
            "mem_mib": round(get_mib(usage), 1),
            "mem_limit_mib": round(get_mib(limit), 1),
        })

    return rows


class DockerStatsSampler:
    """Collects snapshots every SAMPLE_INTERVAL_SECONDS in a thread; each snapshot is stamped with unix time."""

    def __init__(self, name_prefix: str) -> None:
        self._name_prefix = name_prefix
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self.samples: list[dict[str, Any]] = []

    def __enter__(self) -> "DockerStatsSampler":
        self._thread.start()

        return self

    def __exit__(self, *_: Any) -> None:
        self._stop.set()
        self._thread.join()

    def _run(self) -> None:
        while not self._stop.is_set():
            started = time.time()
            try:
                rows = get_docker_stats(self._name_prefix)
                # `docker stats --no-stream` averages over ~1-2 s; stamp with the middle of the call.
                self.samples.append({"at_unix": (started + time.time()) / 2, "containers": rows})
            except (subprocess.SubprocessError, OSError, ValueError, KeyError):
                pass
            self._stop.wait(max(0.0, SAMPLE_INTERVAL_SECONDS - (time.time() - started)))


def get_samples_between(samples: list[dict[str, Any]], start_unix: float, end_unix: float) -> list[dict[str, Any]]:
    return [s for s in samples if start_unix <= s["at_unix"] < end_unix]


def get_container_means(samples: list[dict[str, Any]]) -> dict[str, dict[str, float]]:
    """Mean CPU % and memory per container over the given snapshots."""
    acc: dict[str, list[tuple[float, float]]] = {}
    for sample in samples:
        for row in sample["containers"]:
            acc.setdefault(row["name"], []).append((row["cpu_percent"], row["mem_mib"]))

    return {
        name: {
            "cpu_percent": round(sum(c for c, _ in values) / len(values), 2),
            "mem_mib": round(sum(m for _, m in values) / len(values), 1),
            "samples": len(values),
        }
        for name, values in sorted(acc.items())
    }
