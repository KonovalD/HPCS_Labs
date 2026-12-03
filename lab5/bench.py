"""Lab 5 stand: C1 bounded queue under a global lock vs an RWLock.

Run from the repo root:
    python -m lab5.bench                       # everything: X_1 + n-thread runs for both locks, 3 repeats each
    python -m lab5.bench --sync rw --mode run  # one configuration
    python -m lab5.bench --duration 1 --warmup 0.2 --repeats 1   # quick smoke run
"""

import argparse
import json
import math
import os
import platform
import statistics
import sys
import threading
from array import array
from dataclasses import dataclass, field
from pathlib import Path
from time import perf_counter_ns
from typing import Any

from constants import (
    LAB5_MEASURE_SECONDS,
    LAB5_QUEUE_CAPACITY,
    LAB5_REPEAT_COUNT,
    LAB5_THREAD_COUNT,
    LAB5_WARMUP_SECONDS,
)
from lab5.bounded_queue import BoundedQueue
from lab5.locks import build_sync

RESULTS_DIR = Path("results") / "lab5"
NS_PER_SECOND = 1_000_000_000
# Item ids are thread_number * stride + seq, so ids from different threads never collide.
ITEM_ID_STRIDE = 10**12

OP_PUT, OP_TAKE, OP_SIZE, OP_PEEK = range(4)
WRITE_OPS = (OP_PUT, OP_TAKE)
READ_OPS = (OP_SIZE, OP_PEEK)
ROLE_WRITE, ROLE_READ = "write", "read"


@dataclass
class RoleRecord:
    count: int = 0
    tau_ns: array = field(default_factory=lambda: array("q"))
    wait_ns: array = field(default_factory=lambda: array("q"))
    cs_ns: array = field(default_factory=lambda: array("q"))


@dataclass
class ThreadResult:
    number: int
    role: str
    write: RoleRecord = field(default_factory=RoleRecord)
    read: RoleRecord = field(default_factory=RoleRecord)
    put_items: array = field(default_factory=lambda: array("q"))
    taken_items: array = field(default_factory=lambda: array("q"))
    bad_sizes: int = 0


def get_role_counts(n: int) -> tuple[int, int]:
    return math.ceil(n / 2), n // 2


def build_thread_ops(number: int) -> list[int]:
    """Odd thread numbers write (put, then take by the same thread); even ones read (size, peek)."""
    return [OP_PUT, OP_TAKE] if number % 2 else [OP_SIZE, OP_PEEK]


def build_single_thread_ops(n: int) -> list[int]:
    """One thread interleaving roles as threads 1..n would (w, r, w, r, ...), i.e. n_w : n_r.

    The cycle covers 2n slots so put/take and size/peek stay balanced when n_w is odd.
    """
    ops: list[int] = []
    writes = reads = 0
    for slot in range(2 * n):
        if (slot % n) % 2 == 0:
            ops.append(WRITE_OPS[writes % 2])
            writes += 1
        else:
            ops.append(READ_OPS[reads % 2])
            reads += 1
    return ops


def run_thread_loop(
    queue: BoundedQueue,
    ops: list[int],
    result: ThreadResult,
    window_ns: list[int],
    barrier: threading.Barrier,
) -> None:
    barrier.wait()
    start_ns, end_ns = window_ns
    put, take, size, peek = queue.put, queue.take, queue.size, queue.peek
    capacity = queue.capacity
    write_rec, read_rec = result.write, result.read
    put_items, taken_items = result.put_items, result.taken_items
    next_id = result.number * ITEM_ID_STRIDE
    item = 0
    while True:
        for op in ops:
            if op == OP_PUT:
                item = next_id
                next_id += 1
            t_call = perf_counter_ns()
            if t_call >= end_ns:
                return
            if op == OP_PUT:
                _, t_acq, t_rel = put(item)
            elif op == OP_TAKE:
                item, t_acq, t_rel = take()
            elif op == OP_SIZE:
                value, t_acq, t_rel = size()
            else:
                value, t_acq, t_rel = peek()
            t_ret = perf_counter_ns()

            if op == OP_PUT:
                put_items.append(item)
            elif op == OP_TAKE:
                taken_items.append(item)
            elif op == OP_SIZE and not 0 <= value <= capacity:
                result.bad_sizes += 1
            if t_call >= start_ns:
                rec = write_rec if op <= OP_TAKE else read_rec
                rec.count += 1
                rec.tau_ns.append(t_ret - t_call)
                rec.wait_ns.append(t_acq - t_call)
                rec.cs_ns.append(t_rel - t_acq)


def get_percentile(sorted_values: list[int], q: float) -> int:
    """Nearest-rank percentile: tau_(ceil(q*N)), 1-based."""
    if not sorted_values:
        return 0
    return sorted_values[max(math.ceil(q * len(sorted_values)), 1) - 1]


def get_role_metrics(records: list[RoleRecord], duration_s: float) -> dict[str, Any]:
    k = len(records)
    counts = [r.count for r in records]
    total = sum(counts)
    taus = sorted(v for r in records for v in r.tau_ns)
    waits_total = sum(sum(r.wait_ns) for r in records)
    wait_max = max((max(r.wait_ns) for r in records if r.wait_ns), default=0)
    cs_count = sum(len(r.cs_ns) for r in records)
    mean = total / k if k else 0.0
    std = math.sqrt(sum((c - mean) ** 2 for c in counts) / k) if k else 0.0
    p50 = get_percentile(taus, 0.5) / 1000
    p99 = get_percentile(taus, 0.99) / 1000
    throughput = total / duration_s
    return {
        "threads": k,
        "ops": total,
        "X_ops_s": throughput,
        "x_per_thread_ops_s": throughput / k if k else 0.0,
        "p50_us": p50,
        "p99_us": p99,
        "h": p99 / p50 if p50 else 0.0,
        "t_wait_max_ms": wait_max / 1e6,
        "w": waits_total / NS_PER_SECOND / (k * duration_s) if k else 0.0,
        "cv": std / mean if mean else 0.0,
        "t_cs_mean_us": sum(sum(r.cs_ns) for r in records) / cs_count / 1000 if cs_count else 0.0,
    }


def run_once(sync_name: str, mode: str, n: int, capacity: int, duration_s: float, warmup_s: float) -> dict[str, Any]:
    queue = BoundedQueue(capacity, build_sync(sync_name))
    if mode == "x1":
        plan = [(1, "mixed", build_single_thread_ops(n))]
    else:
        plan = [(i, ROLE_WRITE if i % 2 else ROLE_READ, build_thread_ops(i)) for i in range(1, n + 1)]

    results = [ThreadResult(number, role) for number, role, _ in plan]
    window_ns = [0, 0]
    barrier = threading.Barrier(len(plan) + 1)
    threads = [
        threading.Thread(target=run_thread_loop, args=(queue, ops, res, window_ns, barrier), name=f"t{number}")
        for (number, _, ops), res in zip(plan, results)
    ]
    for t in threads:
        t.start()
    start_ns = perf_counter_ns() + int(warmup_s * NS_PER_SECOND)
    window_ns[:] = [start_ns, start_ns + int(duration_s * NS_PER_SECOND)]
    barrier.wait()
    for t in threads:
        t.join()

    violations = queue.get_invariant_violations(
        (i for r in results for i in r.put_items), (i for r in results for i in r.taken_items)
    )
    bad_sizes = sum(r.bad_sizes for r in results)
    if bad_sizes:
        violations.append(f"size() returned a value outside [0, {capacity}] {bad_sizes} times")

    write_m = get_role_metrics([r.write for r in results if r.role != ROLE_READ], duration_s)
    read_m = get_role_metrics([r.read for r in results if r.role != ROLE_WRITE], duration_s)
    if mode == "run":
        total_m = get_role_metrics([r.write if r.role == ROLE_WRITE else r.read for r in results], duration_s)
    else:
        total_ops = write_m["ops"] + read_m["ops"]
        total_m = {"ops": total_ops, "X_ops_s": total_ops / duration_s}

    return {
        "write": write_m,
        "read": read_m,
        "total": total_m,
        "per_thread_ops": [r.write.count + r.read.count for r in results],
        "invariant_violations": violations,
        "final_size": queue.get_state()[1],
        "items_put": sum(len(r.put_items) for r in results),
    }


def get_median_metrics(runs: list[Any]) -> Any:
    """Median of three repeats, taken leaf by leaf over identically shaped results."""
    first = runs[0]
    if isinstance(first, dict):
        return {key: get_median_metrics([r[key] for r in runs]) for key in first}
    if isinstance(first, list) and first and isinstance(first[0], (int, float)):
        return [statistics.median(values) for values in zip(*runs)]
    if isinstance(first, list):
        return sorted({v for r in runs for v in r})
    if isinstance(first, (int, float)) and not isinstance(first, bool):
        return statistics.median(runs)
    return first


def run_series(sync_name: str, mode: str, args: argparse.Namespace) -> dict[str, Any]:
    runs = []
    for repeat in range(1, args.repeats + 1):
        run = run_once(sync_name, mode, args.threads, args.capacity, args.duration, args.warmup)
        status = "OK" if not run["invariant_violations"] else f"VIOLATED: {run['invariant_violations']}"
        print(
            f"  [{sync_name}/{mode}] repeat {repeat}: X={run['total']['X_ops_s']:,.0f} ops/s "
            f"(w {run['write']['X_ops_s']:,.0f}, r {run['read']['X_ops_s']:,.0f}); invariants {status}",
            flush=True,
        )
        runs.append(run)
    series = {"sync": sync_name, "mode": mode, "runs": runs, "median": get_median_metrics(runs)}
    save_json(f"{mode}_{sync_name}.json", series)
    return series


def get_ratio(rw: float, g: float) -> dict[str, float]:
    """RW / G, or the difference RW - G when G is zero (as the lab spec prescribes)."""
    return {"ratio": rw / g} if g else {"difference": rw - g}


def build_summary(series: dict[str, dict[str, Any]], args: argparse.Namespace) -> dict[str, Any]:
    n = args.threads
    n_w, n_r = get_role_counts(n)
    x1 = {s: series[f"x1_{s}"]["median"] for s in ("global", "rw")}
    run = {s: series[f"run_{s}"]["median"] for s in ("global", "rw")}

    t_cs_w = x1["global"]["write"]["t_cs_mean_us"]
    t_cs_r = x1["global"]["read"]["t_cs_mean_us"]
    t_cs_bar_us = (n_w * t_cs_w + n_r * t_cs_r) / n
    x_bound = 1e6 / t_cs_bar_us if t_cs_bar_us else 0.0

    x_g, x_rw = run["global"]["total"]["X_ops_s"], run["rw"]["total"]["X_ops_s"]
    x1_g, x1_rw = x1["global"]["total"]["X_ops_s"], x1["rw"]["total"]["X_ops_s"]
    s_g, s_rw = x_g / x1_g, x_rw / x1_rw
    speedup = {
        "S_n_global": s_g,
        "E_n_global": s_g / n,
        "S_n_rw": s_rw,
        "E_n_rw": s_rw / n,
        "S_w": run["rw"]["write"]["X_ops_s"] / run["global"]["write"]["X_ops_s"],
        "S_r": run["rw"]["read"]["X_ops_s"] / run["global"]["read"]["X_ops_s"],
        "S_sum": x_rw / x_g,
        "rho_global": x_g * t_cs_bar_us / 1e6,
    }

    comparison: dict[str, Any] = {}
    for role in ("write", "read"):
        g, rw = run["global"][role], run["rw"][role]
        phi_g = g["X_ops_s"] / x_g
        phi_rw = rw["X_ops_s"] / x_rw
        rows = {
            "X_ops_s": (g["X_ops_s"], rw["X_ops_s"]),
            "x_per_thread_ops_s": (g["x_per_thread_ops_s"], rw["x_per_thread_ops_s"]),
            "p50_us": (g["p50_us"], rw["p50_us"]),
            "p99_us": (g["p99_us"], rw["p99_us"]),
            "h": (g["h"], rw["h"]),
            "t_wait_max_ms": (g["t_wait_max_ms"], rw["t_wait_max_ms"]),
            "w": (g["w"], rw["w"]),
            "cv": (g["cv"], rw["cv"]),
            "phi": (phi_g, phi_rw),
        }
        comparison[role] = {k: {"global": a, "rw": b, **get_ratio(b, a)} for k, (a, b) in rows.items()}

    return {
        "stand": {
            "n": n,
            "n_w": n_w,
            "n_r": n_r,
            "capacity": args.capacity,
            "language": f"Python {platform.python_version()} ({platform.python_implementation()})",
            "gil_enabled": getattr(sys, "_is_gil_enabled", lambda: True)(),
            "logical_cores": os.cpu_count(),
            "platform": platform.platform(),
            "duration_s": args.duration,
            "warmup_s": args.warmup,
            "repeats": args.repeats,
            "X1_global_ops_s": x1_g,
            "X1_rw_ops_s": x1_rw,
            "invariants_ok": all(not r["invariant_violations"] for s in series.values() for r in s["runs"]),
        },
        "t_cs": {"write_us": t_cs_w, "read_us": t_cs_r, "mean_weighted_us": t_cs_bar_us, "X_bound_ops_s": x_bound},
        "global": run["global"],
        "rw": run["rw"],
        "speedup": speedup,
        "comparison": comparison,
    }


def save_json(name: str, data: Any) -> Path:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    path = RESULTS_DIR / name
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
    return path


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--sync", choices=("global", "rw"), default="global")
    parser.add_argument("--mode", choices=("all", "run", "x1"), default="all",
                        help="all: x1 and run for both locks plus the summary; run: n threads; x1: one thread")
    parser.add_argument("--threads", type=int, default=LAB5_THREAD_COUNT)
    parser.add_argument("--capacity", type=int, default=LAB5_QUEUE_CAPACITY)
    parser.add_argument("--duration", type=float, default=LAB5_MEASURE_SECONDS)
    parser.add_argument("--warmup", type=float, default=LAB5_WARMUP_SECONDS)
    parser.add_argument("--repeats", type=int, default=LAB5_REPEAT_COUNT)
    return parser


def main() -> None:
    args = build_arg_parser().parse_args()
    if args.mode != "all":
        series = run_series(args.sync, args.mode, args)
        print(json.dumps(series["median"], indent=2, ensure_ascii=False))
        return

    series = {}
    for mode in ("x1", "run"):
        for sync_name in ("global", "rw"):
            series[f"{mode}_{sync_name}"] = run_series(sync_name, mode, args)
    summary = build_summary(series, args)
    path = save_json("summary.json", summary)
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    print(f"saved: {path}")


if __name__ == "__main__":
    main()
