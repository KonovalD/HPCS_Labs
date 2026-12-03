import asyncio
import http.client
import json
from typing import Any
from urllib.parse import urlsplit

from constants import WORKER_HTTP_TIMEOUT_SECONDS


class RecordFetchError(Exception):
    """The web service did not return the record (non-200 answer or connection error)."""


class RecordFetchProcessor:
    """Fetches a surgery-queue record from the web service (stdlib HTTP in a thread, no extra dependencies)."""

    def __init__(self, web_url: str) -> None:
        parsed = urlsplit(web_url)
        self._host = parsed.hostname or "web"
        self._port = parsed.port or 80

    async def get_record(self, record_id: int) -> dict[str, Any]:
        return await asyncio.to_thread(self._get_record_blocking, record_id)

    def _get_record_blocking(self, record_id: int) -> dict[str, Any]:
        # A fresh connection per task, so kube-proxy spreads workers' requests over the web pods.
        conn = http.client.HTTPConnection(self._host, self._port, timeout=WORKER_HTTP_TIMEOUT_SECONDS)
        try:
            conn.request("GET", f"/surgery-queue/{record_id}")
            response = conn.getresponse()
            body = response.read()
        except OSError as exc:
            raise RecordFetchError(f"GET /surgery-queue/{record_id}: {exc!r}") from exc
        finally:
            conn.close()

        if response.status != 200:
            raise RecordFetchError(f"GET /surgery-queue/{record_id}: HTTP {response.status}")

        return json.loads(body)
