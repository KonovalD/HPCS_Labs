"""Lab 3, step 5: Prometheus on the infra node sees every web pod, cAdvisor CFS counters, kube-state-metrics,
postgres-exporter; `kubectl top pods` returns data."""

import json
import time
from typing import Any

import pytest

from loadgen.prometheus_api import PrometheusClient
from tests.conftest import PROMETHEUS_URL, save_json
from tests.lab3_utils import INFRA_NODE, NAMESPACE, get_pods, run_kubectl, scale_web_deployment

pytestmark = pytest.mark.lab3_stage5

MONITORING_REPLICAS = 2
MONITORING_APPS = ("prometheus", "kube-state-metrics", "postgres-exporter")
SERIES_WAIT_SECONDS = 90

QUERIES = {
    "web_requests_by_pod": 'sum by (pod, node) (http_requests_total{job="web"})',
    "cfs_periods_web": 'container_cpu_cfs_periods_total{namespace="surgery-queue", container="web"}',
    "cfs_throttled_web": 'container_cpu_cfs_throttled_periods_total{namespace="surgery-queue", container="web"}',
    "replicas_ready": 'kube_deployment_status_replicas_ready{namespace="surgery-queue", deployment="web"}',
    "pg_up": 'pg_up{job="postgres"}',
}


@pytest.fixture(scope="module")
def two_replicas() -> None:
    scale_web_deployment(MONITORING_REPLICAS)
    yield
    scale_web_deployment(1)


def get_series(client: PrometheusClient) -> dict[str, list[dict[str, Any]]]:
    now = time.time()

    return {name: client.get_instant(query, now) for name, query in QUERIES.items()}


def check_series_complete(series: dict[str, list[dict[str, Any]]], web_pods: set[str]) -> bool:
    by_pod = {s["metric"].get("pod") for s in series["web_requests_by_pod"]}
    cfs_pods = {s["metric"].get("pod") for s in series["cfs_periods_web"]}
    ready = series["replicas_ready"]

    return (
        web_pods <= by_pod and web_pods <= cfs_pods and bool(series["cfs_throttled_web"])
        and bool(ready) and float(ready[0]["value"][1]) == len(web_pods)
        and bool(series["pg_up"]) and series["pg_up"][0]["value"][1] == "1"
    )


def test_monitoring_on_infra_node() -> None:
    placement = {app: [p["spec"]["nodeName"] for p in get_pods(app)] for app in MONITORING_APPS}

    assert all(nodes == [INFRA_NODE] for nodes in placement.values()), placement


def test_prometheus_series(two_replicas: None) -> None:
    client = PrometheusClient(PROMETHEUS_URL)
    web_pods = {p["metadata"]["name"] for p in get_pods("web")}
    series: dict[str, list[dict[str, Any]]] = {}
    started = time.perf_counter()
    while time.perf_counter() - started < SERIES_WAIT_SECONDS:
        try:
            series = get_series(client)
        except OSError:
            series = {}
        if series and check_series_complete(series, web_pods):
            break
        time.sleep(2)

    summary = {
        "waited_s": round(time.perf_counter() - started, 1),
        "web_pods": sorted(web_pods),
        "series": {name: [{"metric": s["metric"], "value": s["value"][1]} for s in rows] for name, rows in series.items()},
    }
    save_json("lab3/stage5_prometheus.json", summary)
    print(f"\nprometheus: {json.dumps(summary, indent=2)}")

    assert series and check_series_complete(series, web_pods), summary


def test_kubectl_top_pods(two_replicas: None) -> None:
    output = run_kubectl("top", "pods", "-n", NAMESPACE)
    save_json("lab3/stage5_top_pods.json", {"output": output.splitlines()})
    print(f"\n{output}")

    web_lines = [line for line in output.splitlines() if line.startswith("web-")]
    assert len(web_lines) >= 1, output
