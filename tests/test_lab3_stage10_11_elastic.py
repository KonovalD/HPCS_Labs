"""Lab 3, steps 10-11: the 30/60/90 s profile on fixed R replicas, then the same profile with the HPA.

Needs results/lab3/series_summary.json (X(1), X(R)) from `pytest -m lab3_stage8_9`. Results: results/lab3/elastic/.
"""

import json
import time
from typing import Any

import pytest

from loadgen.generator import build_paths
from loadgen.k8s_metrics import get_elastic_run_series
from loadgen.prometheus_api import PrometheusClient
from loadgen.stepped import save_run
from tests.conftest import PROMETHEUS_URL, get_seeded_ids
from tests.lab2_utils import wait_for_web_targets
from tests.lab3_utils import (
    ELASTIC_DIR, HPA_MANIFEST, MAX_REPLICAS, NAMESPACE, build_elastic_segments, get_pods, run_kubectl,
    run_lab3_profile, scale_web_deployment, wait_for_hpa_replicas,
)

pytestmark = pytest.mark.lab3_stage10_11

PROMETHEUS_SETTLE_SECONDS = 20


def run_elastic_profile(mode: str, extra_meta: dict[str, Any]) -> dict[str, Any]:
    segments = build_elastic_segments()
    paths = build_paths(get_seeded_ids())
    pods_before = sorted(p["metadata"]["name"] for p in get_pods("web"))

    result = run_lab3_profile(paths, generator_limit=None, segments=segments)

    time.sleep(PROMETHEUS_SETTLE_SECONDS)
    start = result["summary"]["start_at_unix"]
    end = start + sum(d for d, _ in segments)
    result["series"] = get_elastic_run_series(PrometheusClient(PROMETHEUS_URL), start, end)
    result["meta"] = {"mode": mode, "segments": segments, "pods_before": pods_before} | extra_meta
    save_run(result, ELASTIC_DIR / f"{mode}.json")

    print(f"\n{mode}: segments={segments}")
    for row in result["steps"]:
        print(f"  segment {row['step']}: target={row['target_rate']} achieved={row['achieved_mean']} "
              f"p99={row['p99_ms']} ms non2xx={row['non_2xx_share']}")
    ready = [v for _, v in result["series"]["replicas_ready"]]
    print(f"  ready replicas: min={min(ready, default=None)} max={max(ready, default=None)}")

    return result


def test_step10_fixed_replicas() -> None:
    run_kubectl("delete", "hpa", "web", "-n", NAMESPACE, "--ignore-not-found")
    scale_web_deployment(MAX_REPLICAS)
    wait_for_web_targets(MAX_REPLICAS)

    result = run_elastic_profile("fixed", {"replicas": MAX_REPLICAS})

    assert len(result["steps"]) == 3
    assert {v for _, v in result["series"]["replicas_ready"]} == {MAX_REPLICAS}, "replica count changed during a fixed run"


def test_step11_hpa() -> None:
    scale_web_deployment(1)
    wait_for_web_targets(1)
    run_kubectl("apply", "-n", NAMESPACE, "-f", str(HPA_MANIFEST))
    try:
        waited = wait_for_hpa_replicas(1)
        hpa_spec = run_kubectl("get", "hpa", "web", "-n", NAMESPACE, "-o", "jsonpath={.spec}")
        result = run_elastic_profile("hpa", {"hpa_wait_s": round(waited, 1), "hpa_spec": json.loads(hpa_spec)})
    finally:
        run_kubectl("delete", "hpa", "web", "-n", NAMESPACE, "--ignore-not-found")
        scale_web_deployment(MAX_REPLICAS)

    assert len(result["steps"]) == 3
    assert result["series"]["desired_replicas"], "no kube_horizontalpodautoscaler_status_desired_replicas series"
