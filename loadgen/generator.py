"""Open-loop (fixed arrival rate) and closed-loop (fixed concurrency) HTTP load generator.

Stdlib only. Open loop: the target rate is split between processes; each process
precomputes its send moments and hands every request to a thread pool, so the
scheduling loop never waits for a response. Latency is measured from the
*scheduled* moment, so queueing inside the generator is not hidden.

Record format (tuple): (scheduled_s, sent_s, done_s, status), times relative to run start.
status: HTTP code, STATUS_TIMEOUT (-1) or STATUS_CONN_ERROR (0).
"""

import argparse
import http.client
import json
import math
import multiprocessing
import os
import random
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlsplit

REQUEST_TIMEOUT_SECONDS = 5.0
RATE_PER_PROCESS = 50
OPEN_LOOP_THREADS_PER_PROCESS = 512
START_DELAY_SECONDS = 2.0
STATUS_TIMEOUT = -1
STATUS_CONN_ERROR = 0

Record = tuple[float, float, float, int]


class _ConnectionHolder(threading.local):
    conn: http.client.HTTPConnection | None = None


def send_request(holder: _ConnectionHolder, host: str, port: int, path: str) -> int:
    # One retry: nginx closes idle/keepalive_requests-exhausted connections, which is not a service error.
    for attempt in range(2):
        reused = holder.conn is not None
        if holder.conn is None:
            holder.conn = http.client.HTTPConnection(host, port, timeout=REQUEST_TIMEOUT_SECONDS)
        try:
            holder.conn.request("GET", path)
            response = holder.conn.getresponse()
            response.read()

            return response.status
        except (TimeoutError, socket.timeout):
            holder.conn.close()
            holder.conn = None

            return STATUS_TIMEOUT
        except (http.client.RemoteDisconnected, ConnectionResetError, BrokenPipeError, http.client.BadStatusLine):
            holder.conn.close()
            holder.conn = None
            if not reused or attempt == 1:
                return STATUS_CONN_ERROR
        except OSError:
            holder.conn.close()
            holder.conn = None

            return STATUS_CONN_ERROR

    return STATUS_CONN_ERROR


def run_open_worker(
    base_url: str, paths: list[str], rate: float, total_s: float, start_at: float, phase_s: float, seed: int
) -> list[Record]:
    parsed = urlsplit(base_url)
    host, port = parsed.hostname or "127.0.0.1", parsed.port or 80
    rng = random.Random(seed)
    holder = _ConnectionHolder()
    records: list[Record] = []
    t0 = time.perf_counter() + (start_at - time.time())
    interval = 1.0 / rate
    count = int(total_s * rate)

    def send_scheduled(path: str, scheduled: float) -> None:
        sent = time.perf_counter() - t0
        status = send_request(holder, host, port, path)
        records.append((scheduled, sent, time.perf_counter() - t0, status))

    with ThreadPoolExecutor(max_workers=OPEN_LOOP_THREADS_PER_PROCESS) as pool:
        for k in range(count):
            scheduled = phase_s + k * interval
            delay = t0 + scheduled - time.perf_counter()
            if delay > 0:
                time.sleep(delay)
            pool.submit(send_scheduled, rng.choice(paths), scheduled)

    return records


def run_open_loop(
    base_url: str, paths: list[str], rate: float, duration_s: float, warmup_s: float, processes: int | None = None
) -> list[Record]:
    """Runs warmup + measured window; returns all records (caller filters the window)."""
    n = processes or max(1, min(os.cpu_count() or 1, math.ceil(rate / RATE_PER_PROCESS)))
    rate_per_process = rate / n
    start_at = time.time() + START_DELAY_SECONDS + 0.1 * n
    args = [
        (base_url, paths, rate_per_process, warmup_s + duration_s, start_at, i / rate, random.randrange(2**31))
        for i in range(n)
    ]
    with multiprocessing.get_context("spawn").Pool(n) as pool:
        chunks = pool.starmap(run_open_worker, args)

    return sorted((r for chunk in chunks for r in chunk), key=lambda r: r[0])


def run_closed_loop(
    base_url: str, paths: list[str], concurrency: int, duration_s: float, warmup_s: float
) -> list[Record]:
    """Each of `concurrency` workers sends the next request only after the previous response."""
    parsed = urlsplit(base_url)
    host, port = parsed.hostname or "127.0.0.1", parsed.port or 80
    t0 = time.perf_counter()
    end = warmup_s + duration_s
    records: list[Record] = []

    def run_worker(seed: int) -> None:
        rng = random.Random(seed)
        holder = _ConnectionHolder()
        while (sent := time.perf_counter() - t0) < end:
            status = send_request(holder, host, port, rng.choice(paths))
            records.append((sent, sent, time.perf_counter() - t0, status))

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        for i in range(concurrency):
            pool.submit(run_worker, i)

    return sorted(records, key=lambda r: r[0])


def build_paths(ids: list[int]) -> list[str]:
    return [f"/surgery-queue/{entry_id}" for entry_id in ids]


def run_cli() -> None:
    from loadgen.stats import get_run_summary

    parser = argparse.ArgumentParser(description="Open/closed loop load generator")
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--mode", choices=["open", "closed", "tasks"], default="open",
                        help="tasks: lab 4, POST /surgery-queue/{id}/tasks at --rate, keeps the created task ids")
    parser.add_argument("--rate", type=float, default=100, help="open loop: requests per second")
    parser.add_argument("--concurrency", type=int, default=10, help="closed loop: workers")
    parser.add_argument("--duration", type=float, default=30)
    parser.add_argument("--warmup", type=float, default=10)
    parser.add_argument("--path", default=None, help="fixed path instead of /surgery-queue/{id}")
    parser.add_argument("--ids", default="1-100", help="id range for /surgery-queue/{id}, e.g. 1-100")
    parser.add_argument("--count", type=int, default=None, help="tasks mode: tasks to create (default rate·duration)")
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args()

    if args.mode == "tasks":
        run_task_cli(args)
        return

    if args.path:
        paths = [args.path]
    else:
        first, last = (int(x) for x in args.ids.split("-"))
        paths = build_paths(list(range(first, last + 1)))

    if args.mode == "open":
        records = run_open_loop(args.base_url, paths, args.rate, args.duration, args.warmup)
        target = args.rate
    else:
        records = run_closed_loop(args.base_url, paths, args.concurrency, args.duration, args.warmup)
        target = None
    summary = get_run_summary(records, target, args.warmup, args.duration)

    print(json.dumps(summary, indent=2))

    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps({"summary": summary, "records": records}), encoding="utf-8")


def run_task_cli(args: argparse.Namespace) -> None:
    from loadgen.task_generator import build_task_summary, run_task_loop, save_task_run

    first, last = (int(x) for x in args.ids.split("-"))
    count = args.count or round(args.rate * args.duration)
    records = run_task_loop(args.base_url, list(range(first, last + 1)), args.rate, count)
    summary = build_task_summary(records, args.rate)

    print(json.dumps({k: v for k, v in summary.items() if k != "task_ids"}, indent=2))

    if args.out:
        save_task_run(records, summary, args.out)


if __name__ == "__main__":
    run_cli()
