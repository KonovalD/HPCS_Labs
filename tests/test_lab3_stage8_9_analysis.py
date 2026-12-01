"""Lab 3, steps 7 (table), 8-9: series table, load imbalance, per-pod chart, USL in the cluster vs Compose.

Reads results/lab3/series/n<N>.json (stage 7) and, for the comparison, results/lab2/cpus1/{series_summary,usl_fit}.json.
"""

import json
import math
from typing import Any

import pytest

from loadgen.analysis import check_generator_limited, get_histogram_quantile, get_imbalance_factor, get_usl_fit
from loadgen.prometheus_metrics import get_le_bound
from tests.conftest import LAB2_DIR, save_json
from tests.lab2_utils import get_best_step
from tests.lab3_utils import LAB3_DIR, MAX_REPLICAS, SERIES_DIR, SERIES_REPLICAS

matplotlib = pytest.importorskip("matplotlib")
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

pytestmark = pytest.mark.lab3_stage8_9

COMPOSE_DIR = LAB2_DIR / "cpus1"
PLOTS_DIR = LAB3_DIR / "plots"
USL_PLOT_MAX_N = 8


@pytest.fixture(scope="module")
def runs() -> dict[int, dict[str, Any]]:
    loaded = {}
    for n in SERIES_REPLICAS:
        path = SERIES_DIR / f"n{n}.json"
        if path.exists():
            loaded[n] = json.loads(path.read_text(encoding="utf-8"))
    missing = sorted(set(SERIES_REPLICAS) - set(loaded))
    if missing:
        pytest.skip(f"runs for N={missing} are missing (pytest -m lab3_stage7)")

    return loaded


def get_pod_step(run: dict[str, Any], step_index: int) -> dict[str, Any]:
    return next(s for s in run["pod_steps"] if s["step"] == step_index)


def get_quantile_ms(buckets: dict[str, float]) -> dict[str, Any]:
    q = get_histogram_quantile(0.99, {get_le_bound(le): c for le, c in buckets.items()})
    if q["value"] is None:
        return {"ms": None, "text": "n/a"}
    if q["beyond_last"]:
        return {"ms": q["value"] * 1000, "text": f"> {q['value'] * 1000:g}"}

    return {"ms": q["value"] * 1000, "text": f"{q['value'] * 1000:.2f}"}


def build_series_row(n: int, run: dict[str, Any]) -> dict[str, Any]:
    best = get_best_step(run)
    pod_step = get_pod_step(run, best["step"])
    p99_server = get_quantile_ms(pod_step["buckets"])

    return {
        "N": n,
        "X": run["summary"]["throughput"],
        "spread": run["summary"]["spread"],
        "at_step": best["step"],
        "at_target_rate": best["target_rate"],
        "p99_client_ms": best["p99_ms"],
        "p99_server_ms": p99_server["ms"],
        "p99_server": p99_server["text"],
        "non_2xx_share": best["non_2xx_share"],
        "throttling_mean": pod_step["throttling_mean"],
        "throttling_max": pod_step["throttling_max"],
        "cpu_by_pod": pod_step["cpu_by_pod"],
        "last_step_share": run["summary"]["last_step_achieved_share"],
        "stop_reason": run["summary"]["stop_reason"],
        "unreached": check_generator_limited(run["summary"]["throughput"], run["steps"][-1], run["meta"]["generator_limit"]),
        "connections_opened": run["summary"]["connections"]["opened"],
    }


def save_figure(fig: Any, name: str) -> str:
    path = PLOTS_DIR / name
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=130, bbox_inches="tight")
    plt.close(fig)

    return str(path)


# ---------- step 7 ----------

def test_step7_series_table(runs: dict[int, dict[str, Any]]) -> None:
    rows = [build_series_row(n, runs[n]) for n in SERIES_REPLICAS]
    save_json("lab3/series_summary.json", {"generator_limit": runs[1]["meta"]["generator_limit"], "rows": rows})

    print()
    for r in rows:
        print({k: v for k, v in r.items() if k != "cpu_by_pod"})

    assert not rows[0]["unreached"], "X(1) is not reached: the series cannot be normalised"


# ---------- step 8 ----------

def build_imbalance_row(n: int, run: dict[str, Any]) -> dict[str, Any]:
    best = get_best_step(run)
    pod_step = get_pod_step(run, best["step"])
    rps = {pod: v for pod, v in pod_step["rps_by_pod"].items() if v is not None}
    busiest, idlest = max(rps, key=rps.get), min(rps, key=rps.get)

    def describe(pod: str) -> dict[str, Any]:
        return {
            "pod": pod,
            "node": run["meta"]["pods"].get(pod),
            "rps": rps[pod],
            "p99_server": get_quantile_ms(pod_step["buckets_by_pod"].get(pod, {})),
            "throttling": pod_step["throttling_by_pod"].get(pod),
            "cpu_cores": pod_step["cpu_by_pod"].get(pod),
        }

    return {
        "N": n,
        "at_step": best["step"],
        "at_target_rate": best["target_rate"],
        "x_max": max(rps.values()),
        "x_avg": sum(rps.values()) / len(rps),
        "I": get_imbalance_factor(rps),
        "busiest": describe(busiest),
        "least_busy": describe(idlest),
        "rps_by_pod": rps,
    }


def test_step8_imbalance(runs: dict[int, dict[str, Any]]) -> None:
    rows = [build_imbalance_row(n, runs[n]) for n in SERIES_REPLICAS if n > 1]
    save_json("lab3/imbalance.json", rows)

    print()
    for r in rows:
        print(f"N={r['N']} I={r['I']:.3f} busiest={r['busiest']} least={r['least_busy']}")

    assert all(1 <= r["I"] <= r["N"] for r in rows), rows


def test_step8_pods_chart(runs: dict[int, dict[str, Any]]) -> None:
    run = runs[MAX_REPLICAS]
    best = get_best_step(run)
    seconds = run["seconds"]
    fig, axes = plt.subplots(2, 1, figsize=(11, 8), sharex=True)
    axes[0].step([r["t"] for r in seconds], [r["target_rate"] for r in seconds], where="post", label="задана")
    axes[0].plot([r["t"] for r in seconds], [r["achieved_rate"] for r in seconds], linewidth=1, label="досягнута (клієнт)")
    axes[0].set_ylabel("запитів/с, разом")
    axes[0].legend()
    axes[0].grid(alpha=0.3)
    for pod, points in sorted(run["pod_series"]["rps"].items()):
        node = run["meta"]["pods"].get(pod, "?").replace("k3d-vos-lab3-", "")
        axes[1].plot([p[0] for p in points], [p[1] for p in points], linewidth=1.2, label=f"{pod} ({node})")
    for ax in axes:
        ax.axvspan(best["window_start_s"], best["end_s"], color="grey", alpha=0.15)
    axes[1].set_ylabel("запитів/с на под (rate 20 с)")
    axes[1].set_xlabel("час від початку прогону, с")
    axes[1].legend(fontsize=7)
    axes[1].grid(alpha=0.3)
    fig.suptitle(f"N = {MAX_REPLICAS}: запити за секунду для кожного пода; сіре — вікно сходинки X(N)")
    fig.tight_layout()
    path = save_figure(fig, f"n{MAX_REPLICAS}_pods_rps.png")

    print(f"\nsaved {path}")

    assert run["pod_series"]["rps"]


# ---------- step 9 ----------

def get_relative_curve(sigma: float, kappa: float, ns: list[float]) -> list[float]:
    return [n / (1 + sigma * (n - 1) + kappa * n * (n - 1)) for n in ns]


def test_step9_usl(runs: dict[int, dict[str, Any]]) -> None:
    rows = [build_series_row(n, runs[n]) for n in SERIES_REPLICAS]
    fit_input = {r["N"]: r["X"] for r in rows if r["N"] == 1 or not r["unreached"]}
    if len([n for n in fit_input if n > 1]) < 2:
        pytest.fail(f"fewer than two reached points with N > 1: {rows}")
    fit = get_usl_fit(fit_input)
    fit["excluded_unreached"] = [r["N"] for r in rows if r["N"] not in fit_input]
    fit["C"] = {str(r["N"]): r["X"] / fit["lambda"] for r in rows}
    fit["C_spread"] = {str(r["N"]): r["spread"] / fit["lambda"] for r in rows}

    compose_rows = json.loads((COMPOSE_DIR / "series_summary.json").read_text(encoding="utf-8"))["rows"]
    compose_fit = json.loads((COMPOSE_DIR / "usl_fit.json").read_text(encoding="utf-8"))
    compose_lambda = compose_fit["lambda"]
    fit["compose"] = {"lambda": compose_lambda, "sigma": compose_fit["sigma"], "kappa": compose_fit["kappa"],
                      "n_star": compose_fit["n_star"]}
    save_json("lab3/usl_fit.json", fit)

    ns = [i / 10 for i in range(10, USL_PLOT_MAX_N * 10 + 1)]
    fig, ax = plt.subplots(figsize=(9, 6))
    ax.plot(ns, ns, linestyle="--", color="grey", label="лінійне C(N) = N")
    ax.plot(ns, get_relative_curve(compose_fit["sigma"], compose_fit["kappa"], ns), color="tab:blue",
            label=f"USL Compose: σ={compose_fit['sigma']:.3f}, κ={compose_fit['kappa']:.4f}")
    ax.plot(ns, get_relative_curve(fit["sigma"], fit["kappa"], ns), color="tab:orange",
            label=f"USL Kubernetes: σ={fit['sigma']:.3f}, κ={fit['kappa']:.4f}")
    ax.errorbar([r["N"] for r in compose_rows], [r["X"] / compose_lambda for r in compose_rows],
                yerr=[r["spread"] / compose_lambda for r in compose_rows], fmt="s", color="tab:blue", capsize=4,
                label=f"Compose, X(1) = {compose_lambda:.0f} запитів/с")
    for r in rows:
        ax.errorbar(r["N"], r["X"] / fit["lambda"], yerr=r["spread"] / fit["lambda"],
                    fmt="o" if r["N"] in fit_input else "x", color="tab:orange", capsize=4)
    ax.plot([], [], "o", color="tab:orange", label=f"Kubernetes, X(1) = {fit['lambda']:.0f} запитів/с")
    if fit["excluded_unreached"]:
        ax.plot([], [], "x", color="tab:orange", label="недосягнута точка (не в підборі)")
    for label, n_star, color in (("Kubernetes", fit["n_star"], "tab:orange"), ("Compose", compose_fit["n_star"], "tab:blue")):
        if n_star and n_star <= USL_PLOT_MAX_N:
            ax.axvline(n_star, color=color, linestyle=":", label=f"N* {label} = {n_star:.2f}")
    ax.set_xlabel("кількість реплік / екземплярів N")
    ax.set_ylabel("C(N) = X(N) / X(1)")
    ax.set_ylim(0, max(4.0, max(fit["C"].values()) * 1.3))
    ax.legend(fontsize=8)
    ax.grid(alpha=0.3)
    path = save_figure(fig, "c_n_compose_vs_k8s.png")

    print(f"\nUSL k8s: {fit}\nsaved {path}")

    assert fit["sigma"] >= 0 and fit["kappa"] >= 0
    assert not math.isnan(fit["lambda"])
