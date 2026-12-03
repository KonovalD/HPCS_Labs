import threading
import time

import pytest

from lab5.bench import build_single_thread_ops, run_once, OP_PEEK, OP_PUT, OP_SIZE, OP_TAKE
from lab5.bounded_queue import BoundedQueue, QueueEmptyError, QueueFullError
from lab5.locks import RWLock, build_sync


@pytest.mark.parametrize("sync_name", ["global", "rw"])
def test_fifo_and_bounds(sync_name: str) -> None:
    queue = BoundedQueue(3, build_sync(sync_name))
    with pytest.raises(QueueEmptyError):
        queue.take()
    for item in (1, 2, 3):
        queue.put(item)
    with pytest.raises(QueueFullError):
        queue.put(4)
    assert queue.size()[0] == 3
    assert queue.peek()[0] == 1
    assert [queue.take()[0] for _ in range(3)] == [1, 2, 3]
    assert queue.get_invariant_violations([1, 2, 3], [1, 2, 3]) == []


@pytest.mark.parametrize("sync_name", ["global", "rw"])
def test_reads_do_not_mutate_fields(sync_name: str) -> None:
    queue = BoundedQueue(16, build_sync(sync_name))
    for item in range(20):
        queue.put(item)
        if item % 3 == 0:
            queue.take()
    before = (queue.get_state(), dict(vars(queue)))
    for _ in range(1000):
        queue.size()
        queue.peek()
    assert (queue.get_state(), dict(vars(queue))) == before


def test_invariant_check_detects_double_take() -> None:
    queue = BoundedQueue(4, build_sync("global"))
    queue.put(1)
    assert queue.get_invariant_violations([1, 2], [2, 2])


def test_rwlock_shares_reads_and_excludes_writer() -> None:
    lock = RWLock()
    lock.acquire_read()
    lock.acquire_read()  # a second reader enters while the first still holds the lock
    writer_in = threading.Event()

    def take_write() -> None:
        lock.acquire_write()
        writer_in.set()
        lock.release_write()

    writer = threading.Thread(target=take_write)
    writer.start()
    assert not writer_in.wait(0.2)
    lock.release_read()
    assert not writer_in.wait(0.1)
    lock.release_read()
    assert writer_in.wait(2)
    writer.join()


def test_rwlock_waiting_writer_blocks_new_readers() -> None:
    lock = RWLock()
    lock.acquire_read()
    writer_in = threading.Event()
    late_reader_in = threading.Event()

    def take_write() -> None:
        lock.acquire_write()
        writer_in.set()
        time.sleep(0.1)
        lock.release_write()

    def take_read() -> None:
        lock.acquire_read()
        late_reader_in.set()
        lock.release_read()

    writer = threading.Thread(target=take_write)
    writer.start()
    time.sleep(0.05)
    reader = threading.Thread(target=take_read)
    reader.start()
    assert not late_reader_in.wait(0.1)  # writer is waiting, so the new reader queues behind it
    lock.release_read()
    assert writer_in.wait(2)
    assert late_reader_in.wait(2)
    assert writer_in.is_set()
    writer.join()
    reader.join()


def test_single_thread_cycle_keeps_role_proportion() -> None:
    ops = build_single_thread_ops(6)
    assert ops.count(OP_PUT) == ops.count(OP_TAKE) == 3
    assert ops.count(OP_SIZE) == ops.count(OP_PEEK) == 3
    assert len(build_single_thread_ops(3)) == 6


@pytest.mark.parametrize("sync_name", ["global", "rw"])
@pytest.mark.parametrize("mode", ["run", "x1"])
def test_short_concurrent_run_keeps_invariants(sync_name: str, mode: str) -> None:
    result = run_once(sync_name, mode, n=6, capacity=16, duration_s=0.3, warmup_s=0.05)
    assert result["invariant_violations"] == []
    assert result["write"]["ops"] > 0 and result["read"]["ops"] > 0
    assert 0 <= result["final_size"] <= 3  # each writer has at most one item in flight
