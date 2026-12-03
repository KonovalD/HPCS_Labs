import sys

from loguru import logger

logger.remove()
logger.add(sys.stderr, level="INFO", format="{time:YYYY-MM-DD HH:mm:ss.SSS} | {level} | {extra[name]} | {message}")

app_logger = logger.bind(name="app")
db_logger = logger.bind(name="db")
worker_logger = logger.bind(name="worker")
