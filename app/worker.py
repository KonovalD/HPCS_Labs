"""Lab 4 worker process: python -m app.worker (own image, Dockerfile.worker)."""

import asyncio
from typing import Any

from prometheus_client import start_http_server
from sqlalchemy import event

from app.core.config import WorkerSettings
from app.core.db import engine, session_factory
from app.core.loggers_setup import worker_logger
from app.services.worker.worker_interface import WorkerInterface


def register_pool_logging() -> None:
    """Lab 4 step 9 (Ф2): log when a DB connection dies (pg_terminate_backend) and when the pool opens a new one."""

    @event.listens_for(engine.sync_engine, "invalidate")
    def log_invalidated(dbapi_connection: Any, connection_record: Any, exception: BaseException | None) -> None:
        worker_logger.warning(f"DB connection invalidated: {exception!r}")

    @event.listens_for(engine.sync_engine, "connect")
    def log_connected(dbapi_connection: Any, connection_record: Any) -> None:
        worker_logger.info("DB connection opened")


async def run_worker(worker_settings: WorkerSettings) -> None:
    try:
        await WorkerInterface(session_factory, worker_settings).run_worker_loop()
    finally:
        await engine.dispose()


def run_cli() -> None:
    worker_settings = WorkerSettings()
    register_pool_logging()
    start_http_server(worker_settings.METRICS_PORT)
    asyncio.run(run_worker(worker_settings))


if __name__ == "__main__":
    run_cli()
