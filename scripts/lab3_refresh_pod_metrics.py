"""Recomputes per-pod step data (pod_steps) of saved lab 3 series runs from Prometheus.

Needed once after switching cAdvisor counters to bracketing samples; works while Prometheus still holds the runs.
Usage: python scripts/lab3_refresh_pod_metrics.py
"""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from loadgen.k8s_metrics import get_step_pod_metrics  # noqa: E402
from loadgen.prometheus_api import PrometheusClient  # noqa: E402
from tests.conftest import PROMETHEUS_URL  # noqa: E402
from tests.lab3_utils import SERIES_DIR, SERIES_REPLICAS  # noqa: E402


def refresh_run(path: Path, client: PrometheusClient) -> None:
    run = json.loads(path.read_text(encoding="utf-8"))
    start = run["summary"]["start_at_unix"]
    pods = list(run["meta"]["pods"])
    run["pod_steps"] = [get_step_pod_metrics(client, start, step, pods) for step in run["steps"]]
    path.write_text(json.dumps(run, ensure_ascii=False, indent=2), encoding="utf-8")
    best = next(s for s in run["pod_steps"] if s["step"] == run["summary"]["at_step"])
    print(f"{path.name}: throttling at X step {best['throttling_by_pod']}")


def main() -> None:
    client = PrometheusClient(PROMETHEUS_URL)
    for n in SERIES_REPLICAS:
        refresh_run(SERIES_DIR / f"n{n}.json", client)


if __name__ == "__main__":
    main()
