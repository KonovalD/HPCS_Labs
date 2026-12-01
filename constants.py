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
