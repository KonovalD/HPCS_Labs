import threading
from typing import Protocol


class SyncPolicy(Protocol):
    def acquire_read(self) -> None: ...
    def release_read(self) -> None: ...
    def acquire_write(self) -> None: ...
    def release_write(self) -> None: ...


class GlobalLock:
    """One mutex for every operation: reads exclude each other as well as writes."""

    def __init__(self) -> None:
        self._lock = threading.Lock()

    def acquire_read(self) -> None:
        self._lock.acquire()

    def release_read(self) -> None:
        self._lock.release()

    def acquire_write(self) -> None:
        self._lock.acquire()

    def release_write(self) -> None:
        self._lock.release()


class RWLock:
    """Readers-writer lock on threading.Condition.

    Policy (writer preference with a bounded reader batch):
    - readers share the lock; writers are exclusive and wait until active readers drain;
    - a waiting writer blocks *new* readers, so a stream of readers cannot starve writers;
    - when a writer releases, the readers waiting at that moment get ``_read_batch`` admissions
      before the next writer, so a stream of writers cannot starve readers; the batch is fixed
      at release time, so readers arriving later cannot stretch it and starve writers in turn.
    """

    def __init__(self) -> None:
        self._cond = threading.Condition(threading.Lock())
        self._active_readers = 0
        self._waiting_readers = 0
        self._waiting_writers = 0
        self._writer_active = False
        self._read_batch = 0

    def acquire_read(self) -> None:
        with self._cond:
            self._waiting_readers += 1
            while self._writer_active or (self._waiting_writers and not self._read_batch):
                self._cond.wait()
            self._waiting_readers -= 1
            if self._read_batch:
                self._read_batch -= 1
            self._active_readers += 1

    def release_read(self) -> None:
        with self._cond:
            self._active_readers -= 1
            if self._active_readers == 0:
                self._cond.notify_all()

    def acquire_write(self) -> None:
        with self._cond:
            self._waiting_writers += 1
            while self._writer_active or self._active_readers or self._read_batch:
                self._cond.wait()
            self._waiting_writers -= 1
            self._writer_active = True

    def release_write(self) -> None:
        with self._cond:
            self._writer_active = False
            self._read_batch = self._waiting_readers
            self._cond.notify_all()


def build_sync(name: str) -> SyncPolicy:
    if name == "global":
        return GlobalLock()
    if name == "rw":
        return RWLock()
    raise ValueError(f"unknown sync policy: {name}")
