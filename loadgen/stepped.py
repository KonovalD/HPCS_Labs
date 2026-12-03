"""Stepped open-loop load profile with per-second records (lab 2, step 5). Stdlib only.

Profile: warmup WARMUP_SECONDS at WARMUP_RATE, then steps of STEP_SECONDS from STEP_START_RATE growing by
STEP_INCREMENT_RATE. The run stops after SATURATED_STEPS_TO_STOP consecutive steps whose achieved rate is below
SATURATION_SHARE of the target, or after the step whose target reached the generator limit G.

Each of `processes` worker processes runs an asyncio HTTP/1.1 client with a keep-alive connection pool, so the
actual send rate does not depend on how long responses take. Latency is measured from the scheduled moment;
the REQUEST_TIMEOUT_SECONDS timeout also counts from it (waiting for a free connection included).

Record format matches loadgen.generator: (scheduled_s, sent_s, done_s, status), times relative to run start;
sent_s is -1 when the request timed out before it was written.
"""

import argparse
import asyncio
import csv
import json
import math
import multiprocessing
import queue
import random
import statistics
import sys
import time
from collections import Counter
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from loadgen.generator import REQUEST_TIMEOUT_SECONDS, STATUS_CONN_ERROR, STATUS_TIMEOUT, Record, build_paths
from loadgen.stats import get_percentile

WARMUP_SECONDS = 10
WARMUP_RATE = 200
STEP_SECONDS = 20
STEP_START_RATE = 200
STEP_INCREMENT_RATE = 200
STEP_TRANSIENT_SECONDS = 5
SATURATION_SHARE = 0.9
SATURATED_STEPS_TO_STOP = 2
MAX_STEPS = 60

PROCESSES_DEFAULT = 8
MAX_CONNECTIONS_PER_PROCESS = 1024
START_DELAY_SECONDS = 3.0
FLUSH_INTERVAL_SECONDS = 0.25
STEP_EVALUATION_DELAY_SECONDS = 1.0
QUEUE_POLL_SECONDS = 0.2
WORKER_DONE = "done"
CPU_SAMPLE = "cpu"
CONNECTIONS_OPENED = "connections_opened"
CONTROLLER_INDEX = -1

STOP_SATURATED = "saturated"
STOP_GENERATOR_LIMIT = "generator_limit"
STOP_MAX_STEPS = "max_steps"


@dataclass(frozen=True)
class Phase:
    index: int  # 0 = warmup, 1.. = steps
    start_s: int
    end_s: int
    rate: float


def build_profile(max_steps: int = MAX_STEPS, step_seconds: int = STEP_SECONDS) -> list[Phase]:
    phases = [Phase(0, 0, WARMUP_SECONDS, WARMUP_RATE)]
    for k in range(1, max_steps + 1):
        start = WARMUP_SECONDS + (k - 1) * step_seconds
        phases.append(Phase(k, start, start + step_seconds, STEP_START_RATE + (k - 1) * STEP_INCREMENT_RATE))

    return phases


def build_segment_profile(segments: list[tuple[int, float]]) -> list[Phase]:
    """Lab 3 step 10: back-to-back segments (duration s, rate req/s), indexed from 1; no warmup."""
    phases, start = [], 0
    for index, (duration, rate) in enumerate(segments, start=1):
        phases.append(Phase(index, start, start + duration, rate))
        start += duration

    return phases


def build_worker_connections(total: int | None, processes: int) -> list[int | None]:
    """Splits the generator's total connection count across worker processes as evenly as possible."""
    if not total:
        return [None] * processes

    return [total // processes + (1 if i < total % processes else 0) for i in range(processes)]


def get_rss_bytes() -> int:
    """Resident memory of the current process; 0 if it cannot be read."""
    try:
        if sys.platform == "win32":
            import ctypes
            from ctypes import wintypes

            class ProcessMemoryCounters(ctypes.Structure):
                _fields_ = [
                    ("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD),
                    ("PeakWorkingSetSize", ctypes.c_size_t), ("WorkingSetSize", ctypes.c_size_t),
                    ("QuotaPeakPagedPoolUsage", ctypes.c_size_t), ("QuotaPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t), ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                    ("PagefileUsage", ctypes.c_size_t), ("PeakPagefileUsage", ctypes.c_size_t),
                ]

            counters = ProcessMemoryCounters()
            counters.cb = ctypes.sizeof(counters)
            kernel32 = ctypes.WinDLL("kernel32")
            kernel32.GetCurrentProcess.restype = wintypes.HANDLE
            psapi = ctypes.WinDLL("psapi")
            psapi.GetProcessMemoryInfo.argtypes = [wintypes.HANDLE, ctypes.c_void_p, wintypes.DWORD]
            if psapi.GetProcessMemoryInfo(kernel32.GetCurrentProcess(), ctypes.byref(counters), counters.cb):
                return int(counters.WorkingSetSize)

            return 0

        import os

        with open("/proc/self/statm", encoding="ascii") as f:
            return int(f.read().split()[1]) * os.sysconf("SC_PAGE_SIZE")
    except (OSError, ValueError, AttributeError):
        return 0


def build_cpu_sample(index: int, t0: float) -> tuple[str, int, float, float, int]:
    return CPU_SAMPLE, index, time.perf_counter() - t0, time.process_time(), get_rss_bytes()


# ---------- worker: asyncio HTTP client ----------

async def read_response(reader: asyncio.StreamReader) -> tuple[int, bool]:
    """Reads one HTTP/1.1 response; returns (status, keep_alive)."""
    status_line = await reader.readline()
    if not status_line:
        raise ConnectionResetError("connection closed before response")

    status = int(status_line.split(b" ", 2)[1])
    length, chunked, keep_alive = 0, False, True
    while True:
        line = await reader.readline()
        if not line:
            raise ConnectionResetError("connection closed inside headers")
        if line in (b"\r\n", b"\n"):
            break
        name, _, value = line.partition(b":")
        name, value = name.strip().lower(), value.strip().lower()
        if name == b"content-length":
            length = int(value)
        elif name == b"transfer-encoding" and b"chunked" in value:
            chunked = True
        elif name == b"connection" and value == b"close":
            keep_alive = False

    if chunked:
        while True:
            size = int((await reader.readline()).split(b";")[0].strip(), 16)
            if size == 0:
                while (await reader.readline()) not in (b"\r\n", b"\n", b""):
                    pass
                break
            await reader.readexactly(size + 2)
    elif length:
        await reader.readexactly(length)

    return status, keep_alive


class HttpClient:
    """Keep-alive connection pool; at most `max_connections` requests in flight at once."""

    def __init__(self, host: str, port: int, max_connections: int) -> None:
        self._host = host
        self._port = port
        self._host_header = f"{host}:{port}"
        self._idle: list[tuple[asyncio.StreamReader, asyncio.StreamWriter]] = []
        self._slots = asyncio.Semaphore(max_connections)

    async def send_get(self, path: str, sent_at: list[float]) -> int:
        request = f"GET {path} HTTP/1.1\r\nHost: {self._host_header}\r\n\r\n".encode()
        async with self._slots:
            for attempt in range(2):
                conn = self._idle.pop() if self._idle else None
                reused = conn is not None
                try:
                    if conn is None:
                        conn = await asyncio.open_connection(self._host, self._port)
                    reader, writer = conn
                    writer.write(request)
                    if not sent_at:
                        sent_at.append(time.perf_counter())
                    await writer.drain()
                    status, keep_alive = await read_response(reader)
                except asyncio.CancelledError:
                    close_connection(conn)
                    raise
                except (OSError, asyncio.IncompleteReadError, ValueError, IndexError):
                    close_connection(conn)
                    # One retry: nginx closes idle/keepalive_requests-exhausted connections, not a service error.
                    if reused and attempt == 0:
                        continue

                    return STATUS_CONN_ERROR

                if keep_alive:
                    self._idle.append(conn)
                else:
                    close_connection(conn)

                return status

        return STATUS_CONN_ERROR


class RotatingHttpClient:
    """Fixed set of keep-alive connections used in turn; each is replaced after `requests_per_connection` requests.

    Lab 3 connection model: slots wait in a FIFO queue, so all of them carry traffic even at a low rate
    (LIFO reuse in HttpClient would keep only the few most recent connections busy).
    """

    def __init__(self, host: str, port: int, connections: int, requests_per_connection: int) -> None:
        self._host = host
        self._port = port
        self._host_header = f"{host}:{port}"
        self._requests_per_connection = requests_per_connection
        self._slots: asyncio.Queue[list[Any]] = asyncio.Queue()
        for _ in range(connections):
            self._slots.put_nowait([None, 0])  # [connection or None, requests sent on it]
        self.opened = 0

    async def send_get(self, path: str, sent_at: list[float]) -> int:
        request = f"GET {path} HTTP/1.1\r\nHost: {self._host_header}\r\n\r\n".encode()
        slot = await self._slots.get()
        try:
            for attempt in range(2):
                reused = slot[0] is not None
                try:
                    if slot[0] is None:
                        slot[0] = await asyncio.open_connection(self._host, self._port)
                        slot[1] = 0
                        self.opened += 1
                    reader, writer = slot[0]
                    writer.write(request)
                    if not sent_at:
                        sent_at.append(time.perf_counter())
                    await writer.drain()
                    status, keep_alive = await read_response(reader)
                except asyncio.CancelledError:
                    self._reset_slot(slot)
                    raise
                except (OSError, asyncio.IncompleteReadError, ValueError, IndexError):
                    self._reset_slot(slot)
                    if reused and attempt == 0:
                        continue

                    return STATUS_CONN_ERROR

                slot[1] += 1
                if not keep_alive or slot[1] >= self._requests_per_connection:
                    self._reset_slot(slot)

                return status

            return STATUS_CONN_ERROR
        finally:
            self._slots.put_nowait(slot)

    @staticmethod
    def _reset_slot(slot: list[Any]) -> None:
        close_connection(slot[0])
        slot[0], slot[1] = None, 0


def close_connection(conn: tuple[asyncio.StreamReader, asyncio.StreamWriter] | None) -> None:
    if conn is not None:
        conn[1].close()


def log_loop_exception(loop: asyncio.AbstractEventLoop, context: dict[str, Any]) -> None:
    # Windows Proactor logs a reset peer while closing an already-dead socket; the request was already recorded.
    if isinstance(context.get("exception"), ConnectionResetError):
        return
    loop.default_exception_handler(context)


async def run_worker_loop(
    base_url: str, paths: list[str], phases: list[Phase], processes: int, worker_index: int,
    start_at: float, stop_event: Any, out_queue: Any, seed: int,
    connections: int | None = None, requests_per_connection: int | None = None,
) -> None:
    asyncio.get_running_loop().set_exception_handler(log_loop_exception)
    parsed = urlsplit(base_url)
    host, port = parsed.hostname or "127.0.0.1", parsed.port or 80
    if connections:
        client: HttpClient | RotatingHttpClient = RotatingHttpClient(host, port, connections, requests_per_connection)
    else:
        client = HttpClient(host, port, MAX_CONNECTIONS_PER_PROCESS)
    rng = random.Random(seed)
    t0 = time.perf_counter() + (start_at - time.time())
    batch: list[Record] = []
    tasks: set[asyncio.Task] = set()
    sending = True

    async def send_scheduled(path: str, scheduled: float) -> None:
        sent_at: list[float] = []
        try:
            async with asyncio.timeout(REQUEST_TIMEOUT_SECONDS):
                status = await client.send_get(path, sent_at)
        except TimeoutError:
            status = STATUS_TIMEOUT
        sent = sent_at[0] - t0 if sent_at else -1.0
        batch.append((scheduled, sent, time.perf_counter() - t0, status))

    async def flush_batches() -> None:
        while sending or tasks:
            await asyncio.sleep(FLUSH_INTERVAL_SECONDS)
            out_queue.put(build_cpu_sample(worker_index, t0))
            if batch:
                out_queue.put(batch[:])
                batch.clear()

    flusher = asyncio.create_task(flush_batches())
    for phase in phases:
        if stop_event.is_set():
            break
        interval = processes / phase.rate
        k = 0
        while (scheduled := phase.start_s + worker_index / phase.rate + k * interval) < phase.end_s:
            # sleep(0) when behind schedule still yields, so response tasks are not starved.
            await asyncio.sleep(max(0.0, scheduled - (time.perf_counter() - t0)))
            if stop_event.is_set():
                break
            task = asyncio.create_task(send_scheduled(rng.choice(paths), scheduled))
            tasks.add(task)
            task.add_done_callback(tasks.discard)
            k += 1

    sending = False
    if tasks:
        await asyncio.gather(*tasks)
    await flusher
    if batch:
        out_queue.put(batch[:])
    out_queue.put((CONNECTIONS_OPENED, getattr(client, "opened", 0)))
    out_queue.put(WORKER_DONE)


_BaseEventLoop = asyncio.ProactorEventLoop if sys.platform == "win32" else asyncio.SelectorEventLoop


class PreciseEventLoop(_BaseEventLoop):
    """Event loop timed by perf_counter.

    monotonic() ticks every ~15.6 ms on Windows, so stock asyncio timers fire up to that much early and
    requests would leave before their scheduled moment (negative latency).
    """

    def __init__(self) -> None:
        super().__init__()
        self._clock_resolution = time.get_clock_info("perf_counter").resolution

    def time(self) -> float:
        return time.perf_counter()


def run_worker(*args: Any) -> None:
    if sys.platform == "win32":
        import ctypes

        # Default Windows wait granularity is ~15.6 ms: sends would come in bursts.
        ctypes.windll.winmm.timeBeginPeriod(1)
    with asyncio.Runner(loop_factory=PreciseEventLoop) as runner:
        runner.run(run_worker_loop(*args))


# ---------- controller ----------

def get_achieved_mean(ok_by_second: Counter, phase: Phase, transient_s: int = STEP_TRANSIENT_SECONDS) -> float:
    window = range(phase.start_s + transient_s, phase.end_s)

    return sum(ok_by_second[s] for s in window) / len(window)


def run_stepped_profile(
    base_url: str, paths: list[str], generator_limit: float | None = None,
    processes: int = PROCESSES_DEFAULT, max_steps: int = MAX_STEPS,
    step_seconds: int = STEP_SECONDS, transient_seconds: int = STEP_TRANSIENT_SECONDS,
    connections: int | None = None, requests_per_connection: int | None = None,
    segments: list[tuple[int, float]] | None = None,
) -> dict[str, Any]:
    """Runs the stepped profile; returns {"summary", "steps", "seconds", "records"}.

    `connections` set: lab 3 model, that many connections in total, each replaced after `requests_per_connection`.
    `segments` set: the profile is these (duration, rate) segments instead of steps; it never stops early and each
    row in "steps" describes a whole segment.
    """
    phases = build_segment_profile(segments) if segments else build_profile(max_steps, step_seconds)
    if segments:
        transient_seconds = 0
    ctx = multiprocessing.get_context("spawn")
    stop_event = ctx.Event()
    out_queue = ctx.Queue()
    start_at = time.time() + START_DELAY_SECONDS + 0.1 * processes
    worker_connections = build_worker_connections(connections, processes)
    workers = [
        ctx.Process(
            target=run_worker,
            args=(
                base_url, paths, phases, processes, i, start_at, stop_event, out_queue, random.randrange(2**31),
                worker_connections[i], requests_per_connection,
            ),
            daemon=True,
        )
        for i in range(processes)
    ]
    for worker in workers:
        worker.start()

    t0 = time.perf_counter() + (start_at - time.time())
    records: list[Record] = []
    cpu_samples: list[tuple[int, float, float, int]] = []
    last_controller_sample = -math.inf
    ok_by_second: Counter = Counter()
    finished = 0
    next_step = 1
    saturated_streak = 0
    stop_reason = STOP_MAX_STEPS
    stopped_at_s = math.inf
    connections_opened = 0

    while finished < processes:
        try:
            item = out_queue.get(timeout=QUEUE_POLL_SECONDS)
        except queue.Empty:
            item = None
        if item == WORKER_DONE:
            finished += 1
        elif isinstance(item, tuple) and item[0] == CPU_SAMPLE:
            cpu_samples.append(item[1:])
        elif isinstance(item, tuple) and item[0] == CONNECTIONS_OPENED:
            connections_opened += item[1]
        elif item:
            records.extend(item)
            ok_by_second.update(int(r[2]) for r in item if 200 <= r[3] < 300)

        now = time.perf_counter() - t0
        if now - last_controller_sample >= FLUSH_INTERVAL_SECONDS:
            cpu_samples.append(build_cpu_sample(CONTROLLER_INDEX, t0)[1:])
            last_controller_sample = now
        while (
            not segments and not stop_event.is_set() and next_step < len(phases)
            and now >= phases[next_step].end_s + STEP_EVALUATION_DELAY_SECONDS
        ):
            phase = phases[next_step]
            achieved = get_achieved_mean(ok_by_second, phase, transient_seconds)
            saturated_streak = saturated_streak + 1 if achieved < SATURATION_SHARE * phase.rate else 0
            print(f"step {phase.index}: target={phase.rate:.0f} achieved={achieved:.1f}", flush=True)
            if saturated_streak >= SATURATED_STEPS_TO_STOP:
                stop_reason = STOP_SATURATED
            elif generator_limit is not None and phase.rate >= generator_limit:
                stop_reason = STOP_GENERATOR_LIMIT
            if stop_reason != STOP_MAX_STEPS:
                stopped_at_s = phase.end_s
                stop_event.set()
            next_step += 1

    for worker in workers:
        worker.join()

    records.sort(key=lambda r: r[0])
    complete_steps = [p for p in phases if p.index > 0 and p.end_s <= stopped_at_s]
    seconds = build_seconds(records, phases, stopped_at_s)
    add_generator_usage(seconds, cpu_samples)
    steps = [build_step_row(records, seconds, p, transient_seconds) for p in complete_steps]
    summary = build_summary(steps, stop_reason, generator_limit, processes, start_at, paths)
    summary["profile"] |= {"step_s": step_seconds, "transient_s": transient_seconds}
    if segments:
        summary["profile"] = {"segments": [list(s) for s in segments], "timeout_s": REQUEST_TIMEOUT_SECONDS}
    summary["connections"] = {
        "total": connections,
        "requests_per_connection": requests_per_connection,
        "opened": connections_opened if connections else None,
    }

    return {"summary": summary, "steps": steps, "seconds": seconds, "records": records}


# ---------- statistics ----------

def get_target_rate(phases: list[Phase], t: int, stopped_at_s: float) -> float:
    if t >= stopped_at_s:
        return 0.0

    return next((p.rate for p in phases if p.start_s <= t < p.end_s), 0.0)


def build_seconds(records: list[Record], phases: list[Phase], stopped_at_s: float) -> list[dict[str, Any]]:
    """Per-second rows; responses are counted in the second they completed, sends in the second they were sent."""
    last = int(max((r[2] for r in records), default=0)) + 1
    sent = Counter(int(r[1]) for r in records if r[1] >= 0)
    done: dict[int, list[Record]] = {}
    for r in records:
        done.setdefault(int(r[2]), []).append(r)

    rows = []
    for t in range(last):
        completed = done.get(t, [])
        ok = sum(1 for r in completed if 200 <= r[3] < 300)
        conn_errors = sum(1 for r in completed if r[3] == STATUS_CONN_ERROR)
        # Timeouts are non-2xx responses (spec); connection errors have no response and no latency.
        latencies = sorted((r[2] - r[0]) * 1000 for r in completed if r[3] != STATUS_CONN_ERROR)
        rows.append({
            "t": t,
            "target_rate": get_target_rate(phases, t, stopped_at_s),
            "send_rate": sent[t],
            "achieved_rate": ok,
            "ok": ok,
            "non_2xx": len(completed) - ok - conn_errors,
            "timeouts": sum(1 for r in completed if r[3] == STATUS_TIMEOUT),
            "conn_errors": conn_errors,
            "p50_ms": round_ms(get_percentile(latencies, 50)),
            "p95_ms": round_ms(get_percentile(latencies, 95)),
            "p99_ms": round_ms(get_percentile(latencies, 99)),
        })

    return rows


def add_generator_usage(seconds: list[dict[str, Any]], samples: list[tuple[int, float, float, int]]) -> None:
    """Adds gen_cpu_cores (CPU-seconds per second over all generator processes) and gen_rss_mb to each row."""
    cpu = [0.0] * len(seconds)
    rss_by_process: dict[int, list[tuple[float, int]]] = {}
    by_process: dict[int, list[tuple[float, float]]] = {}
    for index, t, cpu_s, rss in samples:
        by_process.setdefault(index, []).append((t, cpu_s))
        rss_by_process.setdefault(index, []).append((t, rss))

    for points in by_process.values():
        points.sort()
        # Spread each CPU increment over the seconds its sampling interval overlaps.
        for (t1, c1), (t2, c2) in zip(points, points[1:]):
            if t2 <= t1:
                continue
            rate = (c2 - c1) / (t2 - t1)
            for s in range(max(0, int(t1)), min(len(cpu), int(t2) + 1)):
                overlap = min(t2, s + 1) - max(t1, s)
                if overlap > 0:
                    cpu[s] += rate * overlap

    for row, cores in zip(seconds, cpu):
        t_end = row["t"] + 1
        rss = 0
        for points in rss_by_process.values():
            before = [value for t, value in points if t <= t_end]
            rss += before[-1] if before else 0
        row["gen_cpu_cores"] = round(cores, 3)
        row["gen_rss_mb"] = round(rss / 2**20, 1)


def round_ms(value: float) -> float | None:
    return None if math.isnan(value) else round(value, 3)


def build_step_row(
    records: list[Record], seconds: list[dict[str, Any]], phase: Phase, transient_s: int = STEP_TRANSIENT_SECONDS,
) -> dict[str, Any]:
    start, end = phase.start_s + transient_s, phase.end_s
    window = [row for row in seconds[start:end]]
    achieved = [row["achieved_rate"] for row in window]
    completed = [r for r in records if start <= r[2] < end]
    responses = [r for r in completed if r[3] != STATUS_CONN_ERROR]
    non_2xx = sum(1 for r in responses if not 200 <= r[3] < 300)
    latencies = sorted((r[2] - r[0]) * 1000 for r in responses)

    return {
        "step": phase.index,
        "target_rate": phase.rate,
        "start_s": phase.start_s,
        "window_start_s": start,
        "end_s": phase.end_s,
        "achieved_mean": round(statistics.fmean(achieved), 3) if achieved else 0.0,
        "achieved_std": round(statistics.stdev(achieved), 3) if len(achieved) > 1 else 0.0,
        "send_rate_mean": round(statistics.fmean(row["send_rate"] for row in window), 3) if window else 0.0,
        "p50_ms": round_ms(get_percentile(latencies, 50)),
        "p99_ms": round_ms(get_percentile(latencies, 99)),
        "non_2xx_share": round(non_2xx / len(responses), 6) if responses else None,
        "conn_errors": sum(1 for r in completed if r[3] == STATUS_CONN_ERROR),
        "gen_cpu_cores_mean": round(statistics.fmean(row.get("gen_cpu_cores", 0.0) for row in window), 3) if window else 0.0,
        "gen_rss_mb_max": max((row.get("gen_rss_mb", 0.0) for row in window), default=0.0),
    }


def build_summary(
    steps: list[dict[str, Any]], stop_reason: str, generator_limit: float | None,
    processes: int, start_at: float, paths: list[str],
) -> dict[str, Any]:
    best = max(steps, key=lambda s: s["achieved_mean"], default=None)

    return {
        "throughput": best["achieved_mean"] if best else 0.0,
        "spread": best["achieved_std"] if best else 0.0,
        "at_step": best["step"] if best else None,
        "at_target_rate": best["target_rate"] if best else None,
        "last_step_achieved_share": round(steps[-1]["achieved_mean"] / steps[-1]["target_rate"], 4) if steps else None,
        "stop_reason": stop_reason,
        "generator_limit": generator_limit,
        "processes": processes,
        "start_at_unix": start_at,
        "paths": len(paths),
        "profile": {
            "warmup_s": WARMUP_SECONDS, "warmup_rate": WARMUP_RATE, "step_s": STEP_SECONDS,
            "step_start_rate": STEP_START_RATE, "step_increment_rate": STEP_INCREMENT_RATE,
            "transient_s": STEP_TRANSIENT_SECONDS, "timeout_s": REQUEST_TIMEOUT_SECONDS,
        },
    }


def save_run(result: dict[str, Any], out_path: Path, raw_path: Path | None = None) -> None:
    """Writes <out>.json (everything except raw records) and <out>.seconds.csv; raw records only if raw_path is given."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    payload = {k: v for k, v in result.items() if k != "records"}
    out_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    with out_path.with_suffix(".seconds.csv").open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(result["seconds"][0]) if result["seconds"] else ["t"])
        writer.writeheader()
        writer.writerows(result["seconds"])
    if raw_path is not None:
        raw_path.parent.mkdir(parents=True, exist_ok=True)
        raw_path.write_text(json.dumps(result["records"]), encoding="utf-8")


def parse_segments(text: str) -> list[tuple[int, float]]:
    """'30:120,60:600' -> [(30, 120.0), (60, 600.0)]."""
    return [(int(d), float(r)) for d, r in (item.split(":") for item in text.split(","))]


def get_generator_limit(path: Path) -> float:
    return float(json.loads(path.read_text(encoding="utf-8"))["G"])


def run_cli() -> None:
    parser = argparse.ArgumentParser(description="Stepped open-loop load profile (lab 2)")
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--path", default=None, help="fixed path, e.g. /noop, instead of /surgery-queue/{id}")
    parser.add_argument("--ids", default="1-100", help="id range for /surgery-queue/{id}, e.g. 1-100")
    limit = parser.add_mutually_exclusive_group()
    limit.add_argument("--generator-limit", type=float, default=None, help="G, requests per second")
    limit.add_argument("--generator-limit-file", type=Path, default=None, help="JSON with key G (from step 6)")
    parser.add_argument("--processes", type=int, default=PROCESSES_DEFAULT)
    parser.add_argument("--max-steps", type=int, default=MAX_STEPS)
    parser.add_argument("--step-seconds", type=int, default=STEP_SECONDS)
    parser.add_argument("--transient-seconds", type=int, default=STEP_TRANSIENT_SECONDS)
    parser.add_argument("--connections", type=int, default=None, help="lab 3: total persistent connections (8·R)")
    parser.add_argument("--requests-per-connection", type=int, default=None, help="lab 3: replace a connection after this many")
    parser.add_argument("--segments", default=None, help="lab 3: profile of segments 'seconds:rate,...', e.g. 30:120,60:600")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--raw", type=Path, default=None, help="also save raw records here")
    args = parser.parse_args()

    if args.path:
        paths = [args.path]
    else:
        first, last = (int(x) for x in args.ids.split("-"))
        paths = build_paths(list(range(first, last + 1)))
    generator_limit = get_generator_limit(args.generator_limit_file) if args.generator_limit_file else args.generator_limit

    if args.connections and not args.requests_per_connection:
        parser.error("--connections needs --requests-per-connection")
    result = run_stepped_profile(
        args.base_url, paths, generator_limit, args.processes, args.max_steps,
        args.step_seconds, args.transient_seconds, args.connections, args.requests_per_connection,
        parse_segments(args.segments) if args.segments else None,
    )
    save_run(result, args.out, args.raw)

    print(json.dumps({"summary": result["summary"], "steps": result["steps"]}, indent=2))


if __name__ == "__main__":
    run_cli()
