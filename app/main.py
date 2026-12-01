import argparse
import signal
import threading
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager

import uvicorn
from fastapi import FastAPI

from app.api.v1.router import api_router
from app.core.config import settings
from app.core.db import engine
from app.core.loggers_setup import app_logger
from app.core.middleware import MetricsMiddleware, PodHeaderMiddleware
from app.exceptions.handlers import register_exception_handlers
from constants import GRACEFUL_SHUTDOWN_TIMEOUT_SECONDS

HANDLED_SIGNALS = (signal.SIGINT, signal.SIGTERM)


@asynccontextmanager
async def run_lifespan(_: FastAPI) -> AsyncIterator[None]:
    app_logger.info(f"Service started, pod={settings.POD_NAME}, db_pool_size={settings.DB_POOL_SIZE}")
    yield

    await engine.dispose()

    app_logger.info("Service stopped, DB pool closed")


app = FastAPI(title="Surgery queue service", lifespan=run_lifespan)
register_exception_handlers(app)
app.include_router(api_router)
app.add_middleware(MetricsMiddleware)
app.add_middleware(PodHeaderMiddleware, pod_name=settings.POD_NAME)


class GracefulServer(uvicorn.Server):
    """Uvicorn server that exits with code 0 after a graceful SIGTERM/SIGINT shutdown."""

    @contextmanager
    def capture_signals(self) -> Iterator[None]:
        # Uvicorn >=0.29 re-raises the caught signal after shutdown, so the process would exit with 143.
        if threading.current_thread() is not threading.main_thread():
            yield
            return

        original_handlers = {sig: signal.signal(sig, self.handle_exit) for sig in HANDLED_SIGNALS}
        try:
            yield
        finally:
            for sig, handler in original_handlers.items():
                signal.signal(sig, handler)

        if self._captured_signals:
            app_logger.info(f"Graceful shutdown on {signal.Signals(self._captured_signals[-1]).name} completed")


def run_server() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    config = uvicorn.Config(
        app,
        host=args.host,
        port=args.port,
        workers=1,
        access_log=False,
        timeout_graceful_shutdown=GRACEFUL_SHUTDOWN_TIMEOUT_SECONDS,
    )
    GracefulServer(config).run()


if __name__ == "__main__":
    run_server()
