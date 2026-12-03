from collections import Counter
from collections.abc import Iterable
from time import perf_counter_ns
from typing import Any

from lab5.locks import SyncPolicy


class QueueFullError(Exception):
    pass


class QueueEmptyError(Exception):
    pass


class BoundedQueue:
    """C1: bounded FIFO task queue on a ring buffer, guarded by an injected sync policy.

    Every public operation returns ``(result, t_acq_ns, t_rel_ns)``: the moment the lock was
    obtained and the moment right before it was released, so the bench can split an
    operation into lock wait and critical section without extra per-thread state.
    """

    def __init__(self, capacity: int, sync: SyncPolicy) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self._capacity = capacity
        self._buffer: list[Any] = [None] * capacity
        self._head = 0
        self._count = 0
        self._sync = sync

    @property
    def capacity(self) -> int:
        return self._capacity

    def put(self, item: Any) -> tuple[None, int, int]:
        sync = self._sync
        sync.acquire_write()
        try:
            t_acq = perf_counter_ns()
            if self._count == self._capacity:
                raise QueueFullError
            self._buffer[(self._head + self._count) % self._capacity] = item
            self._count += 1
            t_rel = perf_counter_ns()
        finally:
            sync.release_write()
        return None, t_acq, t_rel

    def take(self) -> tuple[Any, int, int]:
        sync = self._sync
        sync.acquire_write()
        try:
            t_acq = perf_counter_ns()
            if self._count == 0:
                raise QueueEmptyError
            item = self._buffer[self._head]
            self._buffer[self._head] = None
            self._head = (self._head + 1) % self._capacity
            self._count -= 1
            t_rel = perf_counter_ns()
        finally:
            sync.release_write()
        return item, t_acq, t_rel

    def size(self) -> tuple[int, int, int]:
        sync = self._sync
        sync.acquire_read()
        try:
            t_acq = perf_counter_ns()
            count = self._count
            t_rel = perf_counter_ns()
        finally:
            sync.release_read()
        return count, t_acq, t_rel

    def peek(self) -> tuple[Any, int, int]:
        sync = self._sync
        sync.acquire_read()
        try:
            t_acq = perf_counter_ns()
            item = self._buffer[self._head] if self._count else None
            t_rel = perf_counter_ns()
        finally:
            sync.release_read()
        return item, t_acq, t_rel

    def get_state(self) -> tuple[int, int, tuple[Any, ...]]:
        """Raw fields, without locking: for checks after all threads have stopped."""
        return self._head, self._count, tuple(self._buffer)

    def get_items(self) -> list[Any]:
        """Queued items in FIFO order, without locking: for checks after all threads have stopped."""
        return [self._buffer[(self._head + i) % self._capacity] for i in range(self._count)]

    def get_invariant_violations(
        self, put_items: Iterable[Any], taken_items: Iterable[Any]
    ) -> list[str]:
        violations: list[str] = []
        if not 0 <= self._count <= self._capacity:
            violations.append(f"size {self._count} outside [0, {self._capacity}]")
        remaining = self.get_items()
        slots_in_use = {(self._head + i) % self._capacity for i in range(self._count)}
        stray = [i for i, v in enumerate(self._buffer) if i not in slots_in_use and v is not None]
        if stray:
            violations.append(f"free slots hold stale items: {stray}")

        put_counter = Counter(put_items)
        taken_counter = Counter(taken_items)
        duplicated_puts = [k for k, c in put_counter.items() if c > 1]
        if duplicated_puts:
            violations.append(f"{len(duplicated_puts)} item ids were put more than once")
        taken_twice = [k for k, c in taken_counter.items() if c > 1]
        if taken_twice:
            violations.append(f"{len(taken_twice)} items were taken more than once")
        never_put = taken_counter.keys() - put_counter.keys()
        if never_put:
            violations.append(f"{len(never_put)} taken items were never put")
        if Counter(remaining) + taken_counter != put_counter:
            violations.append("put items != taken items + items still queued")
        return violations
