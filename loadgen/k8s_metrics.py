"""Per-pod server data for a stepped run in the k3d cluster, taken from Prometheus (lab 3, steps 7-8 and 12).

Every query is limited to the pods of the run: cAdvisor keeps series of deleted pods for a few minutes.
The step window is the counted part of the step, [window_start_s, end_s).
"""

import math
import statistics
from typing import Any

from loadgen.prometheus_api import PrometheusClient
from loadgen.prometheus_metrics import REQUEST_SELECTOR, get_le_bound

NAMESPACE = "surgery-queue"
RANGE_STEP_SECONDS = 5


def build_pod_regex(pods: list[str]) -> str:
    return "|".join(sorted(pods))


# cAdvisor refreshes its counters every 10-17 s and exposes its own timestamps, so a 20 s window may hold a single
# sample and increase() returns nothing. Counters are taken from the raw samples bracketing the window instead.
CADVISOR_LOOKAROUND_SECONDS = 30


def build_step_queries(window_s: int, pods: list[str]) -> dict[str, str]:
    w = f"{window_s}s"
    request = f'{REQUEST_SELECTOR},pod=~"{build_pod_regex(pods)}"'

    return {
        "buckets": f"sum by (le) (increase(http_request_duration_seconds_bucket{{{request}}}[{w}]))",
        "buckets_by_pod": f"sum by (pod, le) (increase(http_request_duration_seconds_bucket{{{request}}}[{w}]))",
        "rps": f"sum by (pod) (increase(http_requests_total{{{request}}}[{w}])) / {window_s}",
    }


def get_counter_deltas(
    client: PrometheusClient, metric: str, pods: list[str], window_start_unix: float, end_unix: float,
    container: str = "web",
) -> dict[str, dict[str, float]]:
    """Per pod: counter increase between the last sample <= window start and the first sample >= window end.

    Falls back to the nearest samples inside the lookaround when there is none on one side.
    """
    selector = f'namespace="{NAMESPACE}",container="{container}",pod=~"{build_pod_regex(pods)}"'
    lookback = int(end_unix - window_start_unix) + 2 * CADVISOR_LOOKAROUND_SECONDS
    rows = client.get_instant(f"{metric}{{{selector}}}[{lookback}s]", end_unix + CADVISOR_LOOKAROUND_SECONDS)
    deltas: dict[str, dict[str, float]] = {}
    for row in rows:
        samples = [(float(t), float(v)) for t, v in row["values"]]
        before = [s for s in samples if s[0] <= window_start_unix] or samples[:1]
        after = [s for s in samples if s[0] >= end_unix] or samples[-1:]
        (t1, v1), (t2, v2) = before[-1], after[0]
        if t2 <= t1:
            continue
        pod = row["metric"]["pod"]
        # One series per container; a restarted container would add a second series of the same pod.
        entry = deltas.setdefault(pod, {"delta": 0.0, "t1": t1, "t2": t2})
        entry["delta"] += v2 - v1
        entry["t1"], entry["t2"] = min(entry["t1"], t1), max(entry["t2"], t2)

    return deltas


def get_cadvisor_step_metrics(
    client: PrometheusClient, pods: list[str], window_start_unix: float, end_unix: float,
) -> dict[str, dict[str, Any]]:
    """CPU cores (usage delta / time delta) and CFS throttling share per pod over the bracketing interval."""
    usage = get_counter_deltas(client, "container_cpu_usage_seconds_total", pods, window_start_unix, end_unix)
    periods = get_counter_deltas(client, "container_cpu_cfs_periods_total", pods, window_start_unix, end_unix)
    throttled = get_counter_deltas(client, "container_cpu_cfs_throttled_periods_total", pods, window_start_unix, end_unix)
    result: dict[str, dict[str, Any]] = {}
    for pod in pods:
        cpu = usage.get(pod)
        n_periods = periods.get(pod, {}).get("delta", 0.0)
        result[pod] = {
            "cpu_cores": cpu["delta"] / (cpu["t2"] - cpu["t1"]) if cpu else None,
            "throttling": throttled.get(pod, {}).get("delta", 0.0) / n_periods if n_periods > 0 else None,
            "interval_s": [round(periods[pod]["t1"] - window_start_unix, 1), round(periods[pod]["t2"] - end_unix, 1)]
            if pod in periods else None,
        }

    return result


def get_by_pod(rows: list[dict[str, Any]]) -> dict[str, float | None]:
    values = {}
    for row in rows:
        value = float(row["value"][1])
        values[row["metric"].get("pod", "?")] = None if math.isnan(value) else value

    return values


def build_buckets(rows: list[dict[str, Any]]) -> dict[str, float]:
    bounds = {get_le_bound(row["metric"]["le"]): round(float(row["value"][1]), 3) for row in rows}

    return {("+Inf" if math.isinf(b) else repr(b)): c for b, c in sorted(bounds.items())}


def get_mean(values: dict[str, float | None]) -> float | None:
    present = [v for v in values.values() if v is not None]

    return statistics.fmean(present) if present else None


def get_step_pod_metrics(
    client: PrometheusClient, start_at_unix: float, step: dict[str, Any], pods: list[str],
) -> dict[str, Any]:
    """Buckets (all pods and per pod), requests/s, CPU cores and CFS throttling share per pod over the step window."""
    window_s = step["end_s"] - step["window_start_s"]
    at = start_at_unix + step["end_s"]
    queries = build_step_queries(window_s, pods)
    buckets_by_pod: dict[str, list[dict[str, Any]]] = {}
    for row in client.get_instant(queries["buckets_by_pod"], at):
        buckets_by_pod.setdefault(row["metric"]["pod"], []).append(row)
    cadvisor = get_cadvisor_step_metrics(client, pods, start_at_unix + step["window_start_s"], at)
    throttling = {pod: m["throttling"] for pod, m in cadvisor.items()}

    return {
        "step": step["step"],
        "at_unix": at,
        "window_s": window_s,
        "buckets": build_buckets(client.get_instant(queries["buckets"], at)),
        "buckets_by_pod": {pod: build_buckets(rows) for pod, rows in sorted(buckets_by_pod.items())},
        "rps_by_pod": get_by_pod(client.get_instant(queries["rps"], at)),
        "cpu_by_pod": {pod: m["cpu_cores"] for pod, m in cadvisor.items()},
        "cadvisor_interval_by_pod": {pod: m["interval_s"] for pod, m in cadvisor.items()},
        "throttling_by_pod": throttling,
        "throttling_mean": get_mean(throttling),
        "throttling_max": max((v for v in throttling.values() if v is not None), default=None),
    }


ELASTIC_STEP_SECONDS = 1
# Two cAdvisor samples (10-17 s apart) are always inside a 30 s window.
ELASTIC_CPU_WINDOW = "30s"


def get_elastic_run_series(client: PrometheusClient, start_unix: float, end_unix: float) -> dict[str, list[list[float]]]:
    """Range series at 1 s resolution for an elasticity run (steps 10-12); pods change during the run, so no pod filter.

    Deleted pods contribute ~0 to the CPU sum, so it is not biased by stale cAdvisor series.
    """
    queries = {
        "replicas_ready": f'kube_deployment_status_replicas_ready{{namespace="{NAMESPACE}",deployment="web"}}',
        "desired_replicas": (
            f'kube_horizontalpodautoscaler_status_desired_replicas{{namespace="{NAMESPACE}",horizontalpodautoscaler="web"}}'
        ),
        "cpu_cores": (
            f'sum(rate(container_cpu_usage_seconds_total{{namespace="{NAMESPACE}",container="web"}}[{ELASTIC_CPU_WINDOW}]))'
        ),
        "server_p99_s": (
            f"histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket{{{REQUEST_SELECTOR}}}[15s])))"
        ),
    }
    series: dict[str, list[list[float]]] = {}
    for name, query in queries.items():
        rows = client.get_range(query, start_unix, end_unix, ELASTIC_STEP_SECONDS)
        series[name] = [[float(ts) - start_unix, float(v)] for ts, v in rows[0]["values"]] if rows else []

    return series


def get_run_pod_series(
    client: PrometheusClient, start_unix: float, end_unix: float, pods: list[str], window_s: int,
) -> dict[str, Any]:
    """Range series every RANGE_STEP_SECONDS for the timeline charts: per pod and for the whole Deployment."""
    w = f"{window_s}s"
    pod_re = build_pod_regex(pods)
    request = f'{REQUEST_SELECTOR},pod=~"{pod_re}"'
    container = f'namespace="{NAMESPACE}",container="web",pod=~"{pod_re}"'
    queries = {
        "rps": f"sum by (pod) (rate(http_requests_total{{{request}}}[{w}]))",
        "cpu": f"sum by (pod) (rate(container_cpu_usage_seconds_total{{{container}}}[{w}]))",
        "server_p99_s": f"histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket{{{request}}}[{w}])))",
        "replicas_ready": f'kube_deployment_status_replicas_ready{{namespace="{NAMESPACE}",deployment="web"}}',
    }
    series: dict[str, Any] = {}
    for name, query in queries.items():
        rows = client.get_range(query, start_unix, end_unix, RANGE_STEP_SECONDS)
        series[name] = {
            row["metric"].get("pod", "all"): [[float(ts) - start_unix, float(v)] for ts, v in row["values"]]
            for row in rows
        }

    return series
