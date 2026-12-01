"""Lab 2, steps 1-2: Prometheus metrics, /livez without DB, X-Pod header, pool size from DB_POOL_SIZE."""

import http.client
import re
from urllib.parse import urlsplit

import pytest

from tests.conftest import BASE_URL, run_compose

pytestmark = pytest.mark.lab2_stage1_2

PROBE_REQUESTS = 20


def get_response(path: str, timeout: float = 5) -> tuple[int, dict[str, str], str]:
    parsed = urlsplit(BASE_URL)
    conn = http.client.HTTPConnection(parsed.hostname, parsed.port or 80, timeout=timeout)
    try:
        conn.request("GET", path)
        response = conn.getresponse()
        body = response.read().decode("utf-8", errors="replace")

        return response.status, {k.lower(): v for k, v in response.getheaders()}, body
    finally:
        conn.close()


def get_instance_metrics() -> str:
    # /metrics is read inside the container: through nginx it would hit an arbitrary instance.
    code = "import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8000/metrics').read().decode())"

    return run_compose("exec", "-T", "web", "python", "-c", code).stdout


def test_livez_and_pod_header(one_instance: list[int]) -> None:
    status, headers, _ = get_response("/livez")

    assert status == 200

    assert headers.get("x-pod")

    status, headers, _ = get_response("/surgery-queue/999999999")

    assert status == 404

    assert headers.get("x-pod"), "X-Pod must be present on error responses too"


def test_metrics_exposed(one_instance: list[int]) -> None:
    for i in range(PROBE_REQUESTS):
        assert get_response(f"/surgery-queue/{one_instance[i % len(one_instance)]}")[0] == 200

    metrics = get_instance_metrics()

    assert re.search(r'http_requests_total\{[^}]*path="/surgery-queue/\{entry_id\}"[^}]*\}', metrics)

    assert not re.search(r'path="/surgery-queue/\d+"', metrics), "path label must be a template"

    bucket_lines = [
        line for line in metrics.splitlines()
        if line.startswith("http_request_duration_seconds_bucket{") and 'path="/surgery-queue/{entry_id}"' in line
    ]
    buckets = [re.search(r'le="([^"]+)"', line).group(1) for line in bucket_lines]

    assert {"0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1.0", "+Inf"} <= set(buckets)

    assert "http_requests_in_progress" in metrics

    assert "process_cpu_seconds_total" in metrics


def test_db_pool_size_from_env(one_instance: list[int]) -> None:
    code = "from app.core.db import engine;print(engine.pool.size(), engine.pool._max_overflow)"
    out = run_compose("exec", "-T", "web", "python", "-c", code).stdout.split()

    assert out == ["5", "0"], out
