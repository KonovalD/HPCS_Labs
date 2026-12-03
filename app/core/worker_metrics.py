"""Lab 4 worker metrics; a separate module so the web /metrics does not export empty worker series."""

from prometheus_client import Counter, Gauge, Histogram

from constants import TASK_DURATION_BUCKETS_SECONDS

WORKER_TASKS = Counter(
    "worker_tasks",
    "Tasks finished by the worker, by outcome: done, failed (error, returned to the queue), lost (stale token), "
    "cancelled (cancellation requested), returned (shutdown deadline hit, returned to the queue).",
    ["result"],
)
WORKER_CLAIMS = Counter(
    "worker_claims",
    "Claim attempts by outcome: task (a task was claimed) or empty (the queue had nothing to claim).",
    ["result"],
)
WORKER_TASK_DURATION = Histogram(
    "worker_task_duration_seconds",
    "Duration of one task step in seconds: claim, fetch, process, store.",
    ["step"],
    buckets=TASK_DURATION_BUCKETS_SECONDS,
)
WORKER_TASKS_IN_FLIGHT = Gauge(
    "worker_tasks_in_flight",
    "Tasks claimed by the worker and not finished yet.",
)

# Pre-create the label sets so every series exists (at 0) from the first scrape.
for _result in ("done", "failed", "lost", "cancelled", "returned"):
    WORKER_TASKS.labels(result=_result)
for _result in ("task", "empty"):
    WORKER_CLAIMS.labels(result=_result)
for _step in ("claim", "fetch", "process", "store"):
    WORKER_TASK_DURATION.labels(step=_step)
