"""Prometheus metrics, registered once at import on the default registry (which also exports process_* metrics)."""

from prometheus_client import Counter, Gauge, Histogram

from constants import HTTP_DURATION_BUCKETS_SECONDS

HTTP_REQUESTS = Counter(
    "http_requests",
    "Number of HTTP requests by method, path template and response code.",
    ["method", "path", "code"],
)
HTTP_REQUEST_DURATION = Histogram(
    "http_request_duration_seconds",
    "HTTP request processing time in seconds.",
    ["method", "path"],
    buckets=HTTP_DURATION_BUCKETS_SECONDS,
)
HTTP_REQUESTS_IN_PROGRESS = Gauge(
    "http_requests_in_progress",
    "Number of HTTP requests being processed.",
)
TASKS_QUEUED = Gauge(
    "tasks_queued",
    "Number of tasks in status queued, refreshed from the database every few seconds.",
)
TASKS_RUNNING = Gauge(
    "tasks_running",
    "Number of tasks in status running, refreshed from the database every few seconds.",
)
