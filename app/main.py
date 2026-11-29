import argparse
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI

from app.api.v1.router import api_router
from app.core.db import engine
from app.core.loggers_setup import app_logger
from app.exceptions.handlers import register_exception_handlers


@asynccontextmanager
async def run_lifespan(_: FastAPI) -> AsyncIterator[None]:
    app_logger.info("Service started")
    yield

    await engine.dispose()

    app_logger.info("Service stopped, DB pool closed")


app = FastAPI(title="Surgery queue service", lifespan=run_lifespan)
register_exception_handlers(app)
app.include_router(api_router)


def run_server() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    uvicorn.run(app, host=args.host, port=args.port, workers=1, access_log=False)


if __name__ == "__main__":
    run_server()
