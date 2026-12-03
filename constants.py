from typing import Final

PRIORITY_MIN: Final[int] = 1
PRIORITY_MAX: Final[int] = 5
PATIENT_CODE_MAX_LENGTH: Final[int] = 32
PROCEDURE_TYPE_MAX_LENGTH: Final[int] = 200

LIST_LIMIT_DEFAULT: Final[int] = 20
LIST_LIMIT_MAX: Final[int] = 100
BIGINT_MAX: Final[int] = 2**63 - 1

DB_POOL_SIZE: Final[int] = 10
DB_POOL_TIMEOUT_SECONDS: Final[int] = 5
DB_CONNECT_TIMEOUT_SECONDS: Final[int] = 3

# Lab 5, variant 11: structure C1 (bounded task queue)
LAB5_QUEUE_CAPACITY: Final[int] = 16
LAB5_THREAD_COUNT: Final[int] = 6
LAB5_MEASURE_SECONDS: Final[float] = 10.0
LAB5_WARMUP_SECONDS: Final[float] = 1.0
LAB5_REPEAT_COUNT: Final[int] = 3
