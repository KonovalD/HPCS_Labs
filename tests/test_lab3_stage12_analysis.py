"""Lab 3, steps 11 (reaction times) and 12: elasticity metrics and comparison charts of the fixed-R and HPA runs.

Reads results/lab3/elastic/{fixed,hpa}.json (stage 10-11) and results/lab3/{series_summary,usl_fit}.json (stage 8-9).
"""

import json
from typing import Any

import pytest

from loadgen.analysis import (
    build_capacity_table, get_elasticity_metrics, get_first_change_time, get_first_decrease_time,
    get_first_reach_time, get_hold_series, get_recovery_time, get_required_replicas,
)
from tests.conftest import save_json
from tests.lab3_utils import CPU_REQUEST_CORES, ELASTIC_DIR, LAB3_DIR, MAX_REPLICAS, get_series_throughputs

matplotlib = pytest.importorskip("matplotlib")
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

pytestmark = pytest.mark.lab3_stage12

MODES = ("fixed", "hpa")
MODE_TITLES = {"fixed": f"без автомасштабування, {MAX_REPLICAS} реплік", "hpa": "HPA, 1…5 реплік"}
P99_RECOVERY_SHARE = 1.2
P99_RECOVERY_HOLD_SECONDS = 10
P99_VIOLATION_SHARE = 2
NOT_REACHED = "не досягнуто"


@pytest.fixture(scope="module")
def runs() -> dict[str, dict[str, Any]]:
    loaded = {}
    for mode in MODES:
        path = ELASTIC_DIR / f"{mode}.json"
        if not path.exists():
            pytest.skip(f"{path} is missing (pytest -m lab3_stage10_11)")
        loaded[mode] = json.loads(path.read_text(encoding="utf-8"))

    return loaded


@pytest.fixture(scope="module")
def capacity() -> dict[int, float]:
    fit = json.loads((LAB3_DIR / "usl_fit.json").read_text(encoding="utf-8"))

    return build_capacity_table(get_series_throughputs(), fit["lambda"], fit["sigma"], fit["kappa"], MAX_REPLICAS)


def get_bounds(run: dict[str, Any]) -> tuple[int, int, int]:
    """Spike start, spike end, profile end (s)."""
    low_s, spike_s, tail_s = (d for d, _ in run["meta"]["segments"])

    return low_s, low_s + spike_s, low_s + spike_s + tail_s


def build_timeline(run: dict[str, Any], capacity: dict[int, float]) -> dict[str, list[Any]]:
    """Per-second z(t), achieved rate, p99, d(t), s(t), desired replicas, CPU relative to requests over the profile."""
    total = get_bounds(run)[2]
    seconds = {row["t"]: row for row in run["seconds"]}
    rows = [seconds.get(t, {}) for t in range(total)]
    z = [row.get("target_rate", 0.0) for row in rows]
    ready = get_hold_series(run["series"]["replicas_ready"], total)
    cpu = get_hold_series(run["series"]["cpu_cores"], total)

    return {
        "t": list(range(total)),
        "z": z,
        "achieved": [row.get("achieved_rate", 0) for row in rows],
        "p99_ms": [row.get("p99_ms") for row in rows],
        "non_2xx": [row.get("non_2xx", 0) for row in rows],
        "conn_errors": [row.get("conn_errors", 0) for row in rows],
        "d": [get_required_replicas(rate, capacity, MAX_REPLICAS) for rate in z],
        "s": ready,
        "desired": get_hold_series(run["series"]["desired_replicas"], total) if run["series"]["desired_replicas"] else [None] * total,
        "cpu_share_pct": [
            c / (s * CPU_REQUEST_CORES) * 100 if c is not None and s else None for c, s in zip(cpu, ready)
        ],
    }


def format_time(value: int | None) -> str:
    return NOT_REACHED if value is None else f"{value} с"


# ---------- step 11 ----------

def test_step11_hpa_times(runs: dict[str, dict[str, Any]], capacity: dict[int, float]) -> None:
    fixed, hpa = runs["fixed"], runs["hpa"]
    spike_start, spike_end, total = get_bounds(hpa)
    timeline = build_timeline(hpa, capacity)
    max_ready = max(v for v in timeline["s"] if v is not None)
    p99_spike_fixed = fixed["steps"][1]["p99_ms"]
    threshold = P99_RECOVERY_SHARE * p99_spike_fixed

    times = {
        "first_desired_change_s": get_first_change_time(timeline["desired"], spike_start, spike_end),
        "max_ready_replicas": max_ready,
        "max_ready_reached_s": get_first_reach_time(timeline["s"], max_ready, spike_start, spike_end),
        "p99_spike_fixed_ms": p99_spike_fixed,
        "p99_recovery_threshold_ms": threshold,
        "p99_recovered_s": get_recovery_time(
            timeline["p99_ms"], threshold, spike_start, spike_end, P99_RECOVERY_HOLD_SECONDS,
        ),
        "first_ready_decrease_after_spike_s": get_first_decrease_time(timeline["s"], spike_end, total),
        "desired_max": max((v for v in timeline["desired"] if v is not None), default=None),
        "hpa_wait_s": hpa["meta"].get("hpa_wait_s"),
    }
    save_json("lab3/elastic/hpa_times.json", times)

    # Raw values only: the Windows console (cp1252) cannot print the Ukrainian "not reached" label.
    print(f"\nHPA times (None = not reached): {times}")

    assert times["desired_max"] and times["desired_max"] > 1, "HPA never asked for more than one replica"


# ---------- step 12 ----------

def test_step12_elasticity(runs: dict[str, dict[str, Any]], capacity: dict[int, float]) -> None:
    p99_0 = runs["fixed"]["steps"][0]["p99_ms"]
    threshold = P99_VIOLATION_SHARE * p99_0
    table: dict[str, Any] = {"capacity": capacity, "p99_0_ms": p99_0, "violation_threshold_ms": threshold}
    for mode, run in runs.items():
        timeline = build_timeline(run, capacity)
        metrics = get_elasticity_metrics(timeline["d"], [s or 0 for s in timeline["s"]])
        metrics["violation_s"] = sum(1 for p in timeline["p99_ms"] if p is not None and p > threshold)
        metrics["non_2xx"] = sum(timeline["non_2xx"])
        metrics["conn_errors"] = sum(timeline["conn_errors"])
        metrics["segments"] = [
            {k: row[k] for k in ("step", "target_rate", "achieved_mean", "p99_ms", "non_2xx_share")} for row in run["steps"]
        ]
        table[mode] = metrics
    save_json("lab3/elastic/elasticity.json", table)

    print(f"\ncapacity X(N): {capacity}; p99_0={p99_0} ms, threshold={threshold} ms")
    for mode in MODES:
        print(f"{mode}: { {k: v for k, v in table[mode].items() if k != 'segments'} }")

    assert table["fixed"]["theta_U"] == 0, "fixed R replicas must never be short"


def test_step12_charts(runs: dict[str, dict[str, Any]], capacity: dict[int, float]) -> None:
    timelines = {mode: build_timeline(run, capacity) for mode, run in runs.items()}
    fig, axes = plt.subplots(4, 2, figsize=(14, 13), sharex=True, sharey="row")
    for col, mode in enumerate(MODES):
        tl = timelines[mode]
        spike_start, spike_end, _ = get_bounds(runs[mode])
        ax = axes[0][col]
        ax.step(tl["t"], tl["z"], where="post", label="задана z(t)")
        ax.plot(tl["t"], tl["achieved"], linewidth=1, label="досягнута")
        ax.set_title(MODE_TITLES[mode])
        ax = axes[1][col]
        ax.plot(tl["t"], [p if p is not None else float("nan") for p in tl["p99_ms"]], linewidth=1, label="p99 клієнта")
        ax.set_yscale("log")
        ax = axes[2][col]
        ax.step(tl["t"], tl["d"], where="post", label="потрібна d(t)")
        ax.step(tl["t"], tl["s"], where="post", label="готові s(t)")
        if any(v is not None for v in tl["desired"]):
            ax.step(tl["t"], [v if v is not None else float("nan") for v in tl["desired"]], where="post",
                    linestyle="--", label="бажана (HPA)")
        ax = axes[3][col]
        ax.plot(tl["t"], [v if v is not None else float("nan") for v in tl["cpu_share_pct"]], linewidth=1,
                label="CPU / requests.cpu, середнє на под")
        ax.axhline(80, color="grey", linestyle=":", label="ціль HPA 80 %")
        ax.set_xlabel("час від початку прогону, с")
        for row in axes:
            row[col].axvspan(spike_start, spike_end, color="orange", alpha=0.08)
            row[col].grid(alpha=0.3, which="both")
            row[col].legend(fontsize=7, loc="upper right")
    for row, label in zip(axes, ("запитів/с", "p99, мс", "реплік", "CPU, % від requests")):
        row[0].set_ylabel(label)
    fig.suptitle("Однаковий профіль: 30 с низький рівень, 60 с стрибок (помаранчеве), 90 с низький рівень")
    fig.tight_layout()
    path = LAB3_DIR / "plots" / "elastic_fixed_vs_hpa.png"
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=130, bbox_inches="tight")
    plt.close(fig)

    print(f"\nsaved {path}")

    assert path.exists()
