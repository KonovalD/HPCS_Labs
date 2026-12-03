"""Lab 4 task-creation mode: POST /surgery-queue/{id}/tasks at a fixed rate, keep the created task ids.

Stdlib only, open loop like generator.run_open_worker: send moments are precomputed and every request goes to a
thread pool, so a slow answer never delays the next send. Rates here are low (up to ~1.3·X(R) tasks/s).

Record format (tuple): (scheduled_s, sent_s, done_s, status, record_id, task_id); task_id is None unless 202.
"""

import http.client
import json
import random
import socket
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from loadgen.generator import REQUEST_TIMEOUT_SECONDS, STATUS_CONN_ERROR, STATUS_TIMEOUT

TASK_THREADS = 64
TASK_START_DELAY_SECONDS = 0.5

TaskRecord = tuple[float, float, float, int, int, int | None]


class _TaskConnectionHolder(threading.local):
    conn: http.client.HTTPConnection | None = None


def save_error(errors: Counter | None, lock: threading.Lock, exc: BaseException) -> None:
    if errors is not None:
        with lock:
            errors[type(exc).__name__] += 1


def send_task_request(
    holder: _TaskConnectionHolder, host: str, port: int, record_id: int,
    errors: Counter | None = None, lock: "threading.Lock | None" = None,
) -> tuple[int, int | None]:
    """Returns (HTTP status or STATUS_*, created task id).

    The only retry: a reused keep-alive connection that the server had already closed (uvicorn drops idle ones after
    5 s) fails with no response at all; the server never read that request, so resending cannot create a second task.
    Timeouts and any other failure are not retried, since the task may already exist.
    `errors` (optional) counts every failure by exception class, retried ones included.
    """
    lock = lock or threading.Lock()
    for attempt in range(2):
        reused = holder.conn is not None
        if holder.conn is None:
            holder.conn = http.client.HTTPConnection(host, port, timeout=REQUEST_TIMEOUT_SECONDS)
        try:
            holder.conn.request("POST", f"/surgery-queue/{record_id}/tasks")
            response = holder.conn.getresponse()
            body = response.read()
        except (TimeoutError, socket.timeout) as exc:
            save_error(errors, lock, exc)
            holder.conn.close()
            holder.conn = None

            return STATUS_TIMEOUT, None
        # ConnectionAbortedError is how Windows (WinError 10053) reports the same closed keep-alive connection.
        except (http.client.RemoteDisconnected, ConnectionResetError, ConnectionAbortedError, BrokenPipeError) as exc:
            save_error(errors, lock, exc)
            holder.conn.close()
            holder.conn = None
            if reused and attempt == 0:
                continue

            return STATUS_CONN_ERROR, None
        except (OSError, http.client.HTTPException) as exc:
            save_error(errors, lock, exc)
            holder.conn.close()
            holder.conn = None

            return STATUS_CONN_ERROR, None

        task_id = json.loads(body)["id"] if response.status == 202 else None

        return response.status, task_id

    return STATUS_CONN_ERROR, None


def run_task_loop(
    base_url: str, record_ids: list[int], rate: float, count: int, seed: int | None = None,
    errors: Counter | None = None,
) -> list[TaskRecord]:
    """Creates `count` tasks at `rate` per second for records drawn from `record_ids`; returns records by send time.

    Pass a Counter as `errors` to get the client-side failures by exception class.
    """
    parsed = urlsplit(base_url)
    host, port = parsed.hostname or "127.0.0.1", parsed.port or 80
    rng = random.Random(seed)
    holder = _TaskConnectionHolder()
    lock = threading.Lock()
    records: list[TaskRecord] = []
    t0 = time.perf_counter() + TASK_START_DELAY_SECONDS

    def send_scheduled(record_id: int, scheduled: float) -> None:
        sent = time.perf_counter() - t0
        status, task_id = send_task_request(holder, host, port, record_id, errors, lock)
        records.append((scheduled, sent, time.perf_counter() - t0, status, record_id, task_id))

    with ThreadPoolExecutor(max_workers=TASK_THREADS) as pool:
        for i in range(count):
            scheduled = i / rate
            delay = t0 + scheduled - time.perf_counter()
            if delay > 0:
                time.sleep(delay)
            pool.submit(send_scheduled, rng.choice(record_ids), scheduled)

    return sorted(records, key=lambda r: r[0])


def build_task_summary(records: list[TaskRecord], rate: float) -> dict[str, Any]:
    created = [r for r in records if r[3] == 202]
    span = max(r[1] for r in records) - min(r[1] for r in records) if len(records) > 1 else 0.0

    return {
        "target_rate": rate,
        "sent": len(records),
        "created": len(created),
        "not_2xx": len(records) - len(created),
        # 0 = connection error, -1 = timeout, otherwise the HTTP code.
        "status_counts": {str(code): n for code, n in sorted(Counter(r[3] for r in records).items())},
        "achieved_send_rate": (len(records) - 1) / span if span > 0 else None,
        "task_ids": [r[5] for r in created],
    }


def save_task_run(records: list[TaskRecord], summary: dict[str, Any], out_path: Path) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps({"summary": summary, "records": records}, indent=1), encoding="utf-8")
