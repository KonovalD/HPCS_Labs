"""Lab 4, step 6 (analysis): X(1) vs 1 / (t_io + t_cpu + T_poll/2), C(W), USL sigma/kappa/W*, chart X(W).

Reads results/lab4/series/w<W>.json written by test_lab4_stage6_throughput.py; runs after it under the same marker.
"""

import json
from typing import Any

import pytest

from loadgen.analysis import get_usl_fit, get_usl_throughput
from tests.conftest import save_json
from tests.lab4_utils import LAB4_DIR, MAX_WORKERS, PLOTS_DIR, POLL_INTERVAL_MS, SERIES_DIR, SERIES_WORKERS

matplotlib = pytest.importorskip("matplotlib")
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

pytestmark = pytest.mark.lab4_stage6

USL_PLOT_MAX_W = 10


@pytest.fixture(scope="module")
def runs() -> dict[int, dict[str, Any]]:
    loaded = {w: json.loads(p.read_text(encoding="utf-8"))
              for w in SERIES_WORKERS if (p := SERIES_DIR / f"w{w}.json").exists()}
    missing = sorted(set(SERIES_WORKERS) - set(loaded))
    if missing:
        pytest.skip(f"runs for W={missing} are missing (test_pool_throughput)")

    return loaded


def build_x1_estimate(step_mean_ms: dict[str, float]) -> dict[str, float]:
    t_io = (step_mean_ms["fetch"] + step_mean_ms["store"]) / 1000
    t_cpu = step_mean_ms["process"] / 1000
    t_poll = POLL_INTERVAL_MS / 1000

    return {"t_io_ms": round(t_io * 1000, 2), "t_cpu_ms": round(t_cpu * 1000, 2),
            "X1_formula": round(1 / (t_io + t_cpu + t_poll / 2), 2)}


def test_usl(runs: dict[int, dict[str, Any]]) -> None:
    x = {w: runs[w]["X"] for w in SERIES_WORKERS}
    fit = get_usl_fit(x)
    lam = fit["lambda"]
    stage2 = json.loads((LAB4_DIR / "stage2_single_worker.json").read_text(encoding="utf-8"))
    claim_s = runs[1]["step_mean_ms"]["claim"] / 1000
    window_estimate = build_x1_estimate(runs[1]["step_mean_ms"])
    summary = {
        "rows": [
            {"W": w, "X": round(r["X"], 2), "spread": round(r["spread"], 2), "C": round(r["X"] / lam, 3),
             "p99_claim_ms": r["p99_claim_ms"], "db_tx_per_s": r["db_tx_per_s"], "db_cpu_cores": r["db_cpu_cores"],
             "worker_cpu_cores_mean": round(sum(r["worker_cpu_cores"].values()) / len(r["worker_cpu_cores"]), 3)
             if r["worker_cpu_cores"] else None,
             "step_mean_ms": r["step_mean_ms"], "drain_s": r["drain_s"], "queue_size": r["queue_size"]}
            for w, r in sorted(runs.items())
        ],
        "X1_measured": round(lam, 2),
        "X1_formula_window": window_estimate,
        "X1_formula_stage2": build_x1_estimate(stage2["step_mean_ms"]),
        # With a non-empty queue the worker never sleeps T_poll; claim time is what the formula leaves out.
        "X1_without_poll_with_claim": round(
            1 / (window_estimate["t_io_ms"] / 1000 + window_estimate["t_cpu_ms"] / 1000 + claim_s), 2,
        ),
        "usl": {k: fit[k] for k in ("lambda", "sigma", "kappa", "fallback", "n_star", "x_at_n_star", "asymptote")},
    }
    save_json("lab4/usl_fit.json", summary)

    ws = [i / 10 for i in range(10, USL_PLOT_MAX_W * 10 + 1)]
    fig, ax = plt.subplots(figsize=(9, 6))
    ax.plot(ws, [lam * w for w in ws], linestyle="--", color="grey", label="лінійне W·X(1)")
    ax.plot(ws, [get_usl_throughput(lam, fit["sigma"], fit["kappa"], w) for w in ws], color="tab:orange",
            label=f"USL: σ={fit['sigma']:.3f}, κ={fit['kappa']:.4f}")
    ax.errorbar(list(x), list(x.values()), yerr=[runs[w]["spread"] for w in x], fmt="o", color="tab:blue",
                capsize=4, label="виміряне X(W) ± σ посекундної кількості")
    if fit["n_star"] and fit["n_star"] <= USL_PLOT_MAX_W:
        ax.axvline(fit["n_star"], color="tab:orange", linestyle=":", label=f"W* = {fit['n_star']:.2f}")
    ax.axvline(MAX_WORKERS, color="grey", linestyle=":", alpha=0.5)
    ax.set_xlabel("кількість воркерів W")
    ax.set_ylabel("X(W), задач/с")
    ax.set_ylim(0, max(max(x.values()) * 1.4, lam * 2))
    ax.legend(fontsize=8)
    ax.grid(alpha=0.3)
    path = PLOTS_DIR / "x_w_usl.png"
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=130, bbox_inches="tight")
    plt.close(fig)

    print(f"\nUSL: {json.dumps(summary, indent=2)}\nsaved {path}")

    assert fit["sigma"] >= 0 and fit["kappa"] >= 0
