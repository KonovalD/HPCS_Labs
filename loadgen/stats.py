"""Summaries over generator records: (scheduled_s, sent_s, done_s, status)."""

import math
import statistics
from typing import Any

from loadgen.generator import STATUS_CONN_ERROR, STATUS_TIMEOUT, Record


def get_percentile(sorted_values: list[float], q: float) -> float:
    """Nearest-rank percentile, q in [0, 100]."""
    if not sorted_values:
        return math.nan

    rank = max(1, math.ceil(q / 100 * len(sorted_values)))

    return sorted_values[rank - 1]


def get_in_flight_average(records: list[Record], start: float, end: float) -> float:
    """Time-weighted mean of (sent - completed) over [start, end): Little's L measured by the generator."""
    busy = sum(max(0.0, min(done, end) - max(sent, start)) for _, sent, done, _ in records)

    return busy / (end - start)


def get_run_summary(records: list[Record], target_rate: float | None, warmup_s: float, duration_s: float) -> dict[str, Any]:
    start, end = warmup_s, warmup_s + duration_s
    window = [r for r in records if start <= r[0] < end]
    ok_done = sum(1 for r in records if 200 <= r[3] < 300 and start <= r[2] < end)
    latencies_ms = sorted((r[2] - r[0]) * 1000 for r in window)
    service_times = [r[2] - r[1] for r in window]
    non_2xx = sum(1 for r in window if not 200 <= r[3] < 300)
    send_rate = sum(1 for r in records if start <= r[1] < end) / duration_s

    return {
        "target_rate": target_rate,
        "achieved_rate": ok_done / duration_s,
        "send_rate": send_rate,
        "requests": len(window),
        "p50_ms": get_percentile(latencies_ms, 50),
        "p95_ms": get_percentile(latencies_ms, 95),
        "p99_ms": get_percentile(latencies_ms, 99),
        "non_2xx_share": non_2xx / len(window) if window else math.nan,
        "timeouts": sum(1 for r in window if r[3] == STATUS_TIMEOUT),
        "conn_errors": sum(1 for r in window if r[3] == STATUS_CONN_ERROR),
        "mean_latency_s": statistics.fmean(latencies_ms) / 1000 if latencies_ms else math.nan,
        "mean_time_in_system_s": statistics.fmean(service_times) if service_times else math.nan,
        "in_flight_avg": get_in_flight_average(records, start, end),
    }


def get_median_summary(summaries: list[dict[str, Any]]) -> dict[str, Any]:
    median: dict[str, Any] = {}
    for key, value in summaries[0].items():
        values = [s[key] for s in summaries]
        median[key] = statistics.median(values) if isinstance(value, (int, float)) and value is not None else value

    return median
