"""Pure calculations for lab 2: histogram quantile with error bound, USL fit, generator-limit check, M4 threshold."""

import math
from typing import Any

GENERATOR_LIMIT_SHARE = 0.9


def get_histogram_quantile(q: float, cumulative: dict[float, float]) -> dict[str, Any]:
    """Quantile by linear interpolation inside the bucket (spec formula).

    `cumulative` maps the upper bound b(i) (seconds, math.inf for +Inf) to the cumulative count c(i).
    Returns value (s), the bucket (b(i-1), b(i)], max_error = b(i) - b(i-1), and beyond_last when the rank
    falls past the last finite bound b(k) (value is then b(k) and the error is unbounded above).
    """
    bounds = sorted(cumulative)
    total = cumulative[math.inf] if math.inf in cumulative else cumulative[bounds[-1]]
    if total <= 0:
        return {"value": None, "bucket": None, "max_error": None, "beyond_last": False, "count": 0}

    rank = q * total
    prev_bound, prev_count = 0.0, 0.0
    for bound in bounds:
        count = cumulative[bound]
        if prev_count < rank <= count:
            if math.isinf(bound):
                break
            value = prev_bound + (bound - prev_bound) * (rank - prev_count) / (count - prev_count)

            return {
                "value": value, "bucket": [prev_bound, bound], "max_error": bound - prev_bound,
                "beyond_last": False, "count": total,
            }
        prev_bound, prev_count = bound, count

    last_finite = max(b for b in bounds if not math.isinf(b))

    return {"value": last_finite, "bucket": [last_finite, math.inf], "max_error": None, "beyond_last": True, "count": total}


def get_share_at_most(cumulative: dict[float, float], threshold: float) -> float | None:
    """Share of observations <= threshold (M4): c(threshold) / c(+Inf)."""
    total = cumulative.get(math.inf, 0.0)

    return cumulative[threshold] / total if total > 0 else None


def get_m4_threshold(p99_server_s: float, bounds: tuple[float, ...]) -> float:
    """Bucket bound nearest to p99; on a tie the larger bound wins."""
    # Rounding makes float ties (e.g. 0.0075 between 0.005 and 0.01) compare equal, so the larger bound wins.
    return min(bounds, key=lambda b: (round(abs(b - p99_server_s), 12), -b))


def check_generator_limited(throughput: float, last_step: dict[str, Any], generator_limit: float) -> bool:
    """Spec step 7: X(N) >= 0.9 G, or the last step still achieved >= 0.9 of its target."""
    last_share = last_step["achieved_mean"] / last_step["target_rate"]

    return throughput >= GENERATOR_LIMIT_SHARE * generator_limit or last_share >= GENERATOR_LIMIT_SHARE


def get_usl_fit(throughputs: dict[int, float]) -> dict[str, Any]:
    """USL fit: least squares for sigma, kappa without intercept over all N > 1; lambda = X(1).

    `throughputs` must contain N = 1 and only the points admitted to the fit.
    """
    lam = throughputs[1]
    relative = {n: x / lam for n, x in throughputs.items()}
    points = [(n - 1, n * (n - 1), n / relative[n] - 1) for n in throughputs if n > 1]
    if len(points) < 2:
        raise ValueError("USL fit needs at least two points with N > 1")

    suu = sum(u * u for u, _, _ in points)
    svv = sum(v * v for _, v, _ in points)
    suv = sum(u * v for u, v, _ in points)
    suy = sum(u * y for u, _, y in points)
    svy = sum(v * y for _, v, y in points)
    det = suu * svv - suv**2
    sigma = (svv * suy - suv * svy) / det
    kappa = (suu * svy - suv * suy) / det
    fallback = None
    if sigma < 0:
        fallback, sigma, kappa = "sigma=0", 0.0, svy / svv
    elif kappa < 0:
        fallback, sigma, kappa = "kappa=0", suy / suu, 0.0
    # Both one-parameter estimates can still be negative (super-linear data); clamp to the physical range.
    sigma, kappa = max(sigma, 0.0), max(kappa, 0.0)

    peak_n = math.sqrt((1 - sigma) / kappa) if kappa > 0 and sigma < 1 else None
    asymptote = lam / sigma if kappa == 0 and sigma > 0 else None

    return {
        "lambda": lam,
        "sigma": sigma,
        "kappa": kappa,
        "fallback": fallback,
        "n_star": peak_n,
        "x_at_n_star": get_usl_throughput(lam, sigma, kappa, peak_n) if peak_n else None,
        "asymptote": asymptote,
        "relative": {str(n): c for n, c in relative.items()},
        "fit_points": [{"N": u + 1, "u": u, "v": v, "y": y} for u, v, y in points],
    }


def get_imbalance_factor(rps_by_pod: dict[str, float]) -> float | None:
    """Lab 3: I = X_max / X_avg over pods; 1 for an even split, N when one pod takes everything."""
    values = [v for v in rps_by_pod.values() if v is not None]
    mean = sum(values) / len(values) if values else 0.0

    return max(values) / mean if mean > 0 else None


def get_usl_throughput(lam: float, sigma: float, kappa: float, n: float) -> float:
    return lam * n / (1 + sigma * (n - 1) + kappa * n * (n - 1))


# ---------- lab 3, steps 11-12: elasticity ----------

def build_capacity_table(measured: dict[int, float], lam: float, sigma: float, kappa: float, max_replicas: int) -> dict[int, float]:
    """X(N) for N = 1..R: measured where the series has it, otherwise from the USL curve with the fitted sigma, kappa."""
    return {n: measured.get(n, get_usl_throughput(lam, sigma, kappa, n)) for n in range(1, max_replicas + 1)}


def get_required_replicas(rate: float, capacity: dict[int, float], max_replicas: int) -> int:
    """d(t) = min{N <= R : X(N) >= z(t)}; R when no such N exists."""
    return next((n for n in range(1, max_replicas + 1) if capacity[n] >= rate), max_replicas)


def get_hold_series(points: list[list[float]], length: int, default: float | None = None) -> list[float | None]:
    """Per-second values t = 0..length-1 from range points [t, v]: the last point at or before t (first one before it)."""
    values: list[float | None] = []
    ordered = sorted(points)
    i = -1
    for t in range(length):
        while i + 1 < len(ordered) and ordered[i + 1][0] <= t:
            i += 1
        values.append(ordered[i][1] if i >= 0 else (ordered[0][1] if ordered else default))

    return values


def get_elasticity_metrics(required: list[int], supplied: list[float]) -> dict[str, float]:
    """SPEC RG elasticity metrics over a run of T seconds: theta_U/O (share of time), a_U/O (mean replicas), W."""
    t_total = len(required)
    under = [max(d - s, 0) for d, s in zip(required, supplied)]
    over = [max(s - d, 0) for d, s in zip(required, supplied)]

    return {
        "T_s": t_total,
        "theta_U": sum(1 for u in under if u > 0) / t_total,
        "theta_O": sum(1 for o in over if o > 0) / t_total,
        "a_U": sum(under) / t_total,
        "a_O": sum(over) / t_total,
        "W_replica_s": sum(supplied),
    }


def get_first_change_time(values: list[float | None], start: int, end: int) -> int | None:
    """Seconds from `start` to the first t in [start, end) where the value differs from its value at `start`."""
    base = values[start]
    hit = next((t for t in range(start, min(end, len(values))) if values[t] != base), None)

    return hit - start if hit is not None else None


def get_first_reach_time(values: list[float | None], target: float, start: int, end: int) -> int | None:
    hit = next((t for t in range(start, min(end, len(values))) if values[t] == target), None)

    return hit - start if hit is not None else None


def get_first_decrease_time(values: list[float | None], start: int, end: int) -> int | None:
    hit = next(
        (t for t in range(max(start, 1), min(end, len(values)))
         if values[t] is not None and values[t - 1] is not None and values[t] < values[t - 1]),
        None,
    )

    return hit - start if hit is not None else None


def get_recovery_time(p99_ms: list[float | None], threshold_ms: float, start: int, end: int, hold_s: int) -> int | None:
    """Seconds from `start` to the first t after which p99 stays below the threshold for `hold_s` seconds in a row."""
    streak = 0
    for t in range(start, min(end, len(p99_ms))):
        streak = streak + 1 if p99_ms[t] is not None and p99_ms[t] < threshold_ms else 0
        if streak == hold_s:
            return t - hold_s + 1 - start

    return None
