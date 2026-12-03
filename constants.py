from typing import Final

PRIORITY_MIN: Final[int] = 1
PRIORITY_MAX: Final[int] = 5
PATIENT_CODE_MAX_LENGTH: Final[int] = 32
PROCEDURE_TYPE_MAX_LENGTH: Final[int] = 200

LIST_LIMIT_DEFAULT: Final[int] = 20
LIST_LIMIT_MAX: Final[int] = 100
BIGINT_MAX: Final[int] = 2**63 - 1

DB_POOL_TIMEOUT_SECONDS: Final[int] = 5
DB_CONNECT_TIMEOUT_SECONDS: Final[int] = 3

# Variant 11, bucket set Г1 (5..1000 ms), in seconds per Prometheus convention.
HTTP_DURATION_BUCKETS_SECONDS: Final[tuple[float, ...]] = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0)
GRACEFUL_SHUTDOWN_TIMEOUT_SECONDS: Final[int] = 20

# Lab 4: task queue.
TASK_SEED_MAX: Final[int] = 2**31 - 1  # seed 0 is excluded: it is the poison seed of failure scenario Ф3
TASK_GAUGES_REFRESH_SECONDS: Final[int] = 5
TASK_DURATION_BUCKETS_SECONDS: Final[tuple[float, ...]] = (
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
)
WORKER_HTTP_TIMEOUT_SECONDS: Final[int] = 5
HEARTBEATS_PER_LEASE: Final[int] = 3  # heartbeat every L / 3 seconds
# Lab 4 step 8: time a stopping worker gives its task; below terminationGracePeriodSeconds (30) to leave room for exit.
WORKER_SHUTDOWN_SECONDS: Final[int] = 25

# Lab 4: synthetic slice and its processing (q_lo / q_hi of variant 11).
SLICE_SIZE: Final[int] = 256
SLICE_LEVELS: Final[int] = 4096
SLICE_Q_LO: Final[float] = 0.05
SLICE_Q_HI: Final[float] = 0.95
