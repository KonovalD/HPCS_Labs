"""Server-side data for a stepped run, taken from Prometheus (lab 2, steps 7-9 and 11).

Per step the window is the counted part of the step, [start + transient, end), i.e. 15 s.
Bucket increments are summed over all web instances (spec: server p99 over a time span).
"""

import math
import statistics
from typing import Any

from loadgen.prometheus_api import PrometheusClient
from loadgen.stepped import STEP_TRANSIENT_SECONDS

REQUEST_SELECTOR = 'job="web",path="/surgery-queue/{entry_id}"'
WEB_SELECTOR = 'job="web"'
RANGE_STEP_SECONDS = 5
SERVER_P99_WINDOW = "15s"
# The scrape of /metrics is itself an in-progress request when the gauge is read.
SCRAPE_IN_PROGRESS = 1


def get_le_bound(le: str) -> float:
    return math.inf if le == "+Inf" else float(le)


def build_step_queries(window_s: int) -> dict[str, str]:
    w = f"{window_s}s"

    return {
        "buckets": f"sum by (le) (increase(http_request_duration_seconds_bucket{{{REQUEST_SELECTOR}}}[{w}]))",
        "cpu": f"increase(process_cpu_seconds_total{{{WEB_SELECTOR}}}[{w}]) / {window_s}",
        "in_flight": f"avg_over_time(http_requests_in_progress{{{WEB_SELECTOR}}}[{w}]) - {SCRAPE_IN_PROGRESS}",
        "rps": f"sum by (instance) (increase(http_requests_total{{{REQUEST_SELECTOR}}}[{w}])) / {window_s}",
    }


def get_per_instance(rows: list[dict[str, Any]]) -> dict[str, float]:
    return {row["metric"].get("instance", "?"): float(row["value"][1]) for row in rows}


def get_step_server_metrics(client: PrometheusClient, start_at_unix: float, step: dict[str, Any]) -> dict[str, Any]:
    """Bucket increments, CPU, in-flight and request rate per instance over the step's counted window."""
    # Lab 2 files have no window_start_s; their transient was the fixed STEP_TRANSIENT_SECONDS.
    window_s = step["end_s"] - step.get("window_start_s", step["start_s"] + STEP_TRANSIENT_SECONDS)
    at = start_at_unix + step["end_s"]
    queries = build_step_queries(window_s)
    buckets = {
        get_le_bound(row["metric"]["le"]): round(float(row["value"][1]), 3)
        for row in client.get_instant(queries["buckets"], at)
    }
    cpu = get_per_instance(client.get_instant(queries["cpu"], at))
    in_flight = get_per_instance(client.get_instant(queries["in_flight"], at))
    rps = get_per_instance(client.get_instant(queries["rps"], at))

    return {
        "step": step["step"],
        "at_unix": at,
        "window_s": window_s,
        "buckets": {("+Inf" if math.isinf(b) else repr(b)): c for b, c in sorted(buckets.items())},
        "cpu_by_instance": cpu,
        "cpu_mean": statistics.fmean(cpu.values()) if cpu else None,
        "in_flight_by_instance": in_flight,
        "in_flight_mean": statistics.fmean(in_flight.values()) if in_flight else None,
        "rps_by_instance": rps,
    }


def get_bucket_counts(server_step: dict[str, Any]) -> dict[float, float]:
    return {get_le_bound(le): count for le, count in server_step["buckets"].items()}


def get_run_series(client: PrometheusClient, start_unix: float, end_unix: float) -> dict[str, Any]:
    """Range series every RANGE_STEP_SECONDS for the timeline charts (step 8)."""
    w = SERVER_P99_WINDOW
    queries = {
        "server_p99_s": (
            f"histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket{{{REQUEST_SELECTOR}}}[{w}])))"
        ),
        "rps": f"sum by (instance) (rate(http_requests_total{{{REQUEST_SELECTOR}}}[{w}]))",
        "cpu": f"rate(process_cpu_seconds_total{{{WEB_SELECTOR}}}[{w}])",
        "in_flight": f"http_requests_in_progress{{{WEB_SELECTOR}}} - {SCRAPE_IN_PROGRESS}",
    }
    series: dict[str, Any] = {}
    for name, query in queries.items():
        rows = client.get_range(query, start_unix, end_unix, RANGE_STEP_SECONDS)
        series[name] = {
            row["metric"].get("instance", "all"): [[float(ts) - start_unix, float(v)] for ts, v in row["values"]]
            for row in rows
        }

    return series
