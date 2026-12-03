"""Lab 4 worker process: python -m app.worker (own image, Dockerfile.worker)."""

import asyncio

from prometheus_client import start_http_server

from app.core.config import WorkerSettings
from app.core.db import engine, session_factory
from app.services.worker.worker_interface import WorkerInterface


async def run_worker(worker_settings: WorkerSettings) -> None:
    try:
        await WorkerInterface(session_factory, worker_settings).run_worker_loop()
    finally:
        await engine.dispose()


def run_cli() -> None:
    worker_settings = WorkerSettings()
    start_http_server(worker_settings.METRICS_PORT)
    asyncio.run(run_worker(worker_settings))


if __name__ == "__main__":
    run_cli()
