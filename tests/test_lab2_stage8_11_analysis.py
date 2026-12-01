"""Lab 2, steps 7 (table), 8-11: tables, charts, bucket error, USL fit and the shared resource, from saved runs.

Reads results/lab2/cpus<WEB_CPUS>/n1..n4.json written by stage 7 (WEB_CPUS defaults to 1.0); needs matplotlib.
Run order inside the module matters only for printing; every test reads the files itself.
"""

import math
from pathlib import Path
from typing import Any

import pytest

from constants import HTTP_DURATION_BUCKETS_SECONDS
from loadgen.analysis import (
    check_generator_limited, get_histogram_quantile, get_m4_threshold, get_share_at_most, get_usl_fit,
    get_usl_throughput,
)
from loadgen.docker_stats import get_container_means, get_samples_between
from loadgen.prometheus_metrics import get_bucket_counts
from loadgen.stepped import STEP_TRANSIENT_SECONDS
from tests.conftest import save_json
from tests.lab2_utils import SERIES_INSTANCES, get_best_step, get_dataset_dir, get_server_step, load_runs

matplotlib = pytest.importorskip("matplotlib")
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

pytestmark = pytest.mark.lab2_stage8_11

TIMELINE_INSTANCES = (1, 4)
USL_MIN_PLOT_N = 8


@pytest.fixture(scope="module")
def dataset() -> tuple[Path, dict[int, dict[str, Any]]]:
    dataset_dir = get_dataset_dir()
    runs = load_runs(dataset_dir)
    if set(runs) != set(SERIES_INSTANCES):
        pytest.skip(f"{dataset_dir}: runs for N={sorted(set(SERIES_INSTANCES) - set(runs))} are missing (stage 7)")

    return dataset_dir, runs


def save_result(dataset_dir: Path, name: str, data: Any) -> None:
    save_json(str((dataset_dir / name).relative_to(dataset_dir.parent.parent)), data)


def save_figure(fig: Any, dataset_dir: Path, name: str) -> Path:
    path = dataset_dir / "plots" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=130, bbox_inches="tight")
    plt.close(fig)

    return path


def format_seconds(value: dict[str, Any]) -> str:
    if value["value"] is None:
        return "n/a"
    if value["beyond_last"]:
        return f"> {value['value'] * 1000:g} ms"

    return f"{value['value'] * 1000:.2f} ms"


def build_series_row(n: int, run: dict[str, Any]) -> dict[str, Any]:
    best = get_best_step(run)
    server = get_server_step(run, best["step"])
    p99_server = get_histogram_quantile(0.99, get_bucket_counts(server))
    generator_limit = run["meta"]["generator_limit"]

    return {
        "N": n,
        "X": run["summary"]["throughput"],
        "spread": run["summary"]["spread"],
        "at_step": best["step"],
        "at_target_rate": best["target_rate"],
        "p99_client_ms": best["p99_ms"],
        "p99_server": format_seconds(p99_server),
        "p99_server_ms": p99_server["value"] * 1000 if p99_server["value"] is not None else None,
        "non_2xx_share": best["non_2xx_share"],
        "cpu_per_instance_cores": server["cpu_mean"],
        "in_flight_per_instance": server["in_flight_mean"],
        "stop_reason": run["summary"]["stop_reason"],
        "generator_limited": check_generator_limited(run["summary"]["throughput"], run["steps"][-1], generator_limit),
    }


def get_fit_throughputs(rows: list[dict[str, Any]]) -> dict[int, float]:
    return {r["N"]: r["X"] for r in rows if r["N"] == 1 or not r["generator_limited"]}


# ---------- step 7 ----------

def test_step7_series_table(dataset: tuple[Path, dict[int, dict[str, Any]]]) -> None:
    dataset_dir, runs = dataset
    rows = [build_series_row(n, runs[n]) for n in SERIES_INSTANCES]
    meta = runs[1]["meta"]
    table = {
        "web_cpus": meta["web_cpus"],
        "generator_limit": meta["generator_limit"],
        "docker": meta["docker"],
        "rows": rows,
    }
    save_result(dataset_dir, "series_summary.json", table)

    print(f"\nweb cpus={meta['web_cpus']:g}, G={meta['generator_limit']:.1f}, docker={meta['docker']}")
    for r in rows:
        print(r)

    fit_points = [n for n in get_fit_throughputs(rows) if n > 1]

    assert not rows[0]["generator_limited"] and len(fit_points) >= 2, (
        "series is generator-limited (spec step 7): halve the web CPU limit and repeat: "
        f"$env:WEB_CPUS='{meta['web_cpus'] / 2:g}'; pytest -m lab2_stage7 -s; pytest -m lab2_stage8_11 -s"
    )


# ---------- step 8 ----------

def draw_instance_panel(ax: Any, series: dict[str, list[list[float]]], label: str) -> None:
    for instance, points in sorted(series.items()):
        ax.plot([p[0] for p in points], [p[1] for p in points], label=instance, linewidth=1)
    ax.set_ylabel(label)
    ax.legend(fontsize=7, loc="upper left")
    ax.grid(alpha=0.3)


@pytest.mark.parametrize("instances", TIMELINE_INSTANCES)
def test_step8_timeline(dataset: tuple[Path, dict[int, dict[str, Any]]], instances: int) -> None:
    dataset_dir, runs = dataset
    run = runs[instances]
    seconds = run["seconds"]
    series = run["prometheus_series"]
    t = [row["t"] for row in seconds]

    fig, axes = plt.subplots(5, 1, figsize=(11, 15), sharex=True)
    axes[0].step(t, [row["target_rate"] for row in seconds], where="post", label="задана")
    axes[0].plot(t, [row["achieved_rate"] for row in seconds], label="досягнута", linewidth=1)
    axes[0].set_ylabel("інтенсивність, запитів/с")
    axes[0].legend()
    axes[0].grid(alpha=0.3)

    axes[1].plot(t, [row["p99_ms"] for row in seconds], label="p99 клієнта (за секунду)", linewidth=1)
    server_p99 = series["server_p99_s"].get("all", [])
    axes[1].plot(
        [p[0] for p in server_p99], [p[1] * 1000 if not math.isnan(p[1]) else None for p in server_p99],
        marker="o", markersize=3, label="p99 сервера (вікно 15 с, крок 5 с)",
    )
    axes[1].set_yscale("log")
    axes[1].set_ylabel("p99, мс")
    axes[1].legend()
    axes[1].grid(alpha=0.3, which="both")

    draw_instance_panel(axes[2], series["rps"], "запитів/с на екземпляр")
    draw_instance_panel(axes[3], series["cpu"], "CPU, ядер")
    draw_instance_panel(axes[4], series["in_flight"], "запитів в обробці")
    axes[4].set_xlabel("час від початку прогону, с")
    fig.suptitle(f"N = {instances}, ліміт CPU web = {run['meta']['web_cpus']:g}")
    fig.tight_layout()
    path = save_figure(fig, dataset_dir, f"n{instances}_timeline.png")

    print(f"\nsaved {path}")

    assert path.exists()


# ---------- step 9 ----------

def test_step9_p99_buckets(dataset: tuple[Path, dict[int, dict[str, Any]]]) -> None:
    dataset_dir, runs = dataset
    run = runs[1]
    rows = []
    for step in run["steps"]:
        quantile = get_histogram_quantile(0.99, get_bucket_counts(get_server_step(run, step["step"])))
        bucket = quantile["bucket"]
        rows.append({
            "step": step["step"],
            "target_rate": step["target_rate"],
            "achieved_mean": step["achieved_mean"],
            "p99_client_ms": step["p99_ms"],
            "p99_server": format_seconds(quantile),
            "bucket_ms": [bucket[0] * 1000, "+Inf" if math.isinf(bucket[1]) else bucket[1] * 1000] if bucket else None,
            "max_error_ms": quantile["max_error"] * 1000 if quantile["max_error"] is not None else "unbounded",
            "observations": quantile["count"],
        })
    save_result(dataset_dir, "n1_p99_buckets.json", rows)

    print()
    for r in rows:
        print(r)

    assert rows


# ---------- step 10 ----------

def test_step10_usl(dataset: tuple[Path, dict[int, dict[str, Any]]]) -> None:
    dataset_dir, runs = dataset
    rows = [build_series_row(n, runs[n]) for n in SERIES_INSTANCES]
    fit_input = get_fit_throughputs(rows)
    if len([n for n in fit_input if n > 1]) < 2:
        pytest.fail("fewer than two N > 1 points are not generator-limited; repeat the series with halved CPU")

    fit = get_usl_fit(fit_input)
    fit["excluded_generator_limited"] = [r["N"] for r in rows if r["N"] not in fit_input]
    fit["C"] = {str(r["N"]): r["X"] / fit["lambda"] for r in rows}
    save_result(dataset_dir, "usl_fit.json", fit)

    n_max = max(USL_MIN_PLOT_N, math.ceil(2 * fit["n_star"]) if fit["n_star"] else 0)
    ns = [i / 10 for i in range(10, n_max * 10 + 1)]
    fig, ax = plt.subplots(figsize=(9, 6))
    ax.plot(ns, [fit["lambda"] * n for n in ns], linestyle="--", label="λN (лінійне масштабування)")
    ax.plot(
        ns, [get_usl_throughput(fit["lambda"], fit["sigma"], fit["kappa"], n) for n in ns],
        label=f"USL: σ={fit['sigma']:.4f}, κ={fit['kappa']:.5f}",
    )
    for r in rows:
        ax.errorbar(
            r["N"], r["X"], yerr=r["spread"], fmt="o" if r["N"] in fit_input else "x", capsize=4, color="black",
        )
    ax.plot([], [], "o", color="black", label="виміряні X(N) ± розкид")
    if fit["excluded_generator_limited"]:
        ax.plot([], [], "x", color="black", label="обмежені генератором (не в підборі)")
    if fit["n_star"]:
        ax.axvline(fit["n_star"], color="grey", linestyle=":", label=f"N* = {fit['n_star']:.2f}")
    ax.set_xlabel("кількість екземплярів N")
    ax.set_ylabel("X(N), запитів/с")
    ax.set_ylim(0, max(max(r["X"] for r in rows) * 1.5, 1))
    ax.legend()
    ax.grid(alpha=0.3)
    path = save_figure(fig, dataset_dir, "usl.png")

    print(f"\nUSL: {fit}\nsaved {path}")

    assert fit["sigma"] >= 0 and fit["kappa"] >= 0


# ---------- step 11 ----------

def build_resource_snapshot(run: dict[str, Any]) -> dict[str, Any]:
    """Containers (docker stats) and generator usage over the counted window of the step where X(N) was reached."""
    best = get_best_step(run)
    start_unix = run["summary"]["start_at_unix"]
    window = (start_unix + best["start_s"] + STEP_TRANSIENT_SECONDS, start_unix + best["end_s"])
    containers = get_container_means(get_samples_between(run["docker_stats"], *window))
    containers_cpu = sum(c["cpu_percent"] for c in containers.values()) / 100

    return {
        "N": run["meta"]["instances"],
        "step": best["step"],
        "target_rate": best["target_rate"],
        "X": run["summary"]["throughput"],
        "containers": containers,
        "generator": {"cpu_cores": best["gen_cpu_cores_mean"], "rss_mb_max": best["gen_rss_mb_max"]},
        "containers_cpu_cores_total": round(containers_cpu, 2),
        "host_cpu_cores_total": round(containers_cpu + best["gen_cpu_cores_mean"], 2),
        "docker_ncpu": run["meta"]["docker"]["ncpu"],
    }


def test_step11_shared_resource(dataset: tuple[Path, dict[int, dict[str, Any]]]) -> None:
    dataset_dir, runs = dataset
    snapshots = {n: build_resource_snapshot(runs[n]) for n in SERIES_INSTANCES}

    first_n1 = runs[1]["steps"][0]
    p99_first = get_histogram_quantile(0.99, get_bucket_counts(get_server_step(runs[1], first_n1["step"])))
    threshold = get_m4_threshold(p99_first["value"], HTTP_DURATION_BUCKETS_SECONDS)
    m4: dict[str, list[dict[str, Any]]] = {}
    for n in TIMELINE_INSTANCES:
        m4[str(n)] = [
            {
                "step": step["step"],
                "target_rate": step["target_rate"],
                "share_le_threshold": get_share_at_most(get_bucket_counts(get_server_step(runs[n], step["step"])), threshold),
            }
            for step in runs[n]["steps"]
        ]

    result = {
        "at_x4": snapshots[4],
        "at_x_by_n": snapshots,
        "m4": {"threshold_s": threshold, "p99_server_first_step_n1_s": p99_first["value"], "series": m4},
    }
    save_result(dataset_dir, "shared_resource.json", result)

    fig, ax = plt.subplots(figsize=(9, 5))
    for n, rows in m4.items():
        ax.plot([r["target_rate"] for r in rows], [r["share_le_threshold"] for r in rows], marker="o", label=f"N = {n}")
    ax.set_xlabel("задана інтенсивність, запитів/с")
    ax.set_ylabel(f"частка запитів ≤ {threshold * 1000:g} мс")
    ax.set_ylim(0, 1.05)
    ax.legend()
    ax.grid(alpha=0.3)
    path = save_figure(fig, dataset_dir, "m4_share.png")

    print(f"\nat X(4): {snapshots[4]}")
    for n, snap in snapshots.items():
        print(f"N={n} at X: containers={snap['containers']} generator={snap['generator']} "
              f"host cores={snap['host_cpu_cores_total']}/{snap['docker_ncpu']}")
    print(f"M4 threshold={threshold}s: {m4}\nsaved {path}")

    assert snapshots[4]["containers"], "no docker stats samples inside the X(4) step window"
