"""Minimal Prometheus HTTP API client (stdlib only)."""

import json
import urllib.parse
import urllib.request
from typing import Any

REQUEST_TIMEOUT_SECONDS = 30


class PrometheusClient:
    def __init__(self, base_url: str) -> None:
        self._base_url = base_url.rstrip("/")

    def get_instant(self, query: str, at_unix: float) -> list[dict[str, Any]]:
        """Instant vector at `at_unix`: [{"metric": {...}, "value": [ts, "v"]}, ...]."""
        return self._get("/api/v1/query", {"query": query, "time": f"{at_unix:.3f}"})

    def get_range(self, query: str, start: float, end: float, step_s: float) -> list[dict[str, Any]]:
        """Range matrix: [{"metric": {...}, "values": [[ts, "v"], ...]}, ...]."""
        params = {"query": query, "start": f"{start:.3f}", "end": f"{end:.3f}", "step": f"{step_s}s"}

        return self._get("/api/v1/query_range", params)

    def _get(self, path: str, params: dict[str, str]) -> list[dict[str, Any]]:
        url = f"{self._base_url}{path}?{urllib.parse.urlencode(params)}"
        with urllib.request.urlopen(url, timeout=REQUEST_TIMEOUT_SECONDS) as response:
            payload = json.loads(response.read())
        if payload.get("status") != "success":
            raise RuntimeError(f"Prometheus query failed: {payload}")

        return payload["data"]["result"]
