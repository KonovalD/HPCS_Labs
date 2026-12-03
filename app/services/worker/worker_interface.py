import asyncio
import os
import random
import time
from collections.abc import Awaitable
from typing import TypeVar

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import WorkerSettings
from app.core.loggers_setup import worker_logger
from app.core.worker_metrics import WORKER_CLAIMS, WORKER_TASK_DURATION, WORKER_TASKS, WORKER_TASKS_IN_FLIGHT
from app.schemas.task import SliceResult, TaskClaim
from app.services.tasks.tasks_db_interface import TasksDBInterface
from app.services.worker.record_fetch_processor import RecordFetchProcessor
from app.services.worker.slice_processor import SliceProcessor
from constants import HEARTBEATS_PER_LEASE

T = TypeVar("T")


class WorkerInterface:
    """Facade for the lab 4 worker: claim a task, fetch its record, process the slice, store the result.

    One task at a time; the pool's parallelism is the number of worker pods W.
    """

    def __init__(self, session_factory: async_sessionmaker[AsyncSession], settings: WorkerSettings) -> None:
        self._session_factory = session_factory
        self._settings = settings
        self._fetcher = RecordFetchProcessor(settings.WEB_URL)
        self._slice = SliceProcessor()
        self._step_totals = {"fetch": 0.0, "process": 0.0, "store": 0.0}
        self._tasks_measured = 0

    async def run_worker_loop(self) -> None:
        s = self._settings
        worker_logger.info(
            f"Worker started, id={s.WORKER_ID}, web={s.WEB_URL}, lease={s.LEASE_SECONDS}s, "
            f"poll={s.POLL_INTERVAL_MS}ms, fail_rate={s.FAIL_RATE}, claim={s.CLAIM_MODE}, store={s.STORE_MODE}"
        )
        while True:
            try:
                await self.requeue_expired_tasks()
                claim = await self.claim_task()
            except (SQLAlchemyError, OSError) as exc:
                worker_logger.error(f"Claim failed: {exc!r}")
                claim = None
            if claim is None:
                await asyncio.sleep(s.POLL_INTERVAL_MS / 1000)
                continue

            await self.run_task(claim)

    async def claim_task(self) -> TaskClaim | None:
        async with self._session_factory() as session:
            claim = await self._measure_step(
                "claim",
                TasksDBInterface(session).claim_task(
                    self._settings.WORKER_ID, self._settings.LEASE_SECONDS, self._settings.CLAIM_MODE
                ),
            )
        WORKER_CLAIMS.labels(result="task" if claim is not None else "empty").inc()

        return claim

    async def requeue_expired_tasks(self) -> None:
        """Lab 4 step 5: before each claim, return tasks whose lease ran out (their worker vanished or froze)."""
        async with self._session_factory() as session:
            expired = await TasksDBInterface(session).requeue_expired_tasks()
        for task in expired:
            worker_logger.warning(
                f"Task {task.id} token={task.token} attempts={task.attempts}: lease expired, now {task.status}"
            )

    async def run_task(self, claim: TaskClaim) -> None:
        WORKER_TASKS_IN_FLIGHT.inc()
        heartbeat = asyncio.create_task(self.run_heartbeat_loop(claim))
        try:
            durations = {}
            started = time.perf_counter()
            await self._measure_step("fetch", self._fetcher.get_record(claim.record_id))
            durations["fetch"] = time.perf_counter() - started

            started = time.perf_counter()
            result = await self._measure_step("process", asyncio.to_thread(self._slice.build_slice_result, claim.seed))
            durations["process"] = time.perf_counter() - started

            self.check_fail_injection(claim)

            started = time.perf_counter()
            stored = await self._measure_step("store", self.save_task_outcome(claim, result))
            durations["store"] = time.perf_counter() - started
        except Exception as exc:
            WORKER_TASKS.labels(result="failed").inc()
            status = await self.switch_task_to_retry(claim)
            worker_logger.error(f"Task {claim.id} token={claim.token} failed: {exc!r}; task status now {status}")
            return
        finally:
            heartbeat.cancel()
            WORKER_TASKS_IN_FLIGHT.dec()

        if not stored:
            WORKER_TASKS.labels(result="lost").inc()
            worker_logger.warning(f"Task {claim.id} token={claim.token}: 0 rows updated on finish, task lost")
            return

        WORKER_TASKS.labels(result="done").inc()
        self.save_step_durations(durations)
        worker_logger.info(
            f"Task {claim.id} done by {self._settings.WORKER_ID}, token={claim.token}, attempts={claim.attempts}, "
            f"fetch={durations['fetch'] * 1000:.1f}ms process={durations['process'] * 1000:.1f}ms "
            f"store={durations['store'] * 1000:.1f}ms; {self.build_step_averages_line()}"
        )

    async def run_heartbeat_loop(self, claim: TaskClaim) -> None:
        """Extends the lease every L / 3 s while the task runs; stops once the token no longer matches."""
        interval = self._settings.LEASE_SECONDS / HEARTBEATS_PER_LEASE
        while True:
            await asyncio.sleep(interval)
            try:
                async with self._session_factory() as session:
                    extended = await TasksDBInterface(session).extend_task_lease(claim, self._settings.LEASE_SECONDS)
            except (SQLAlchemyError, OSError) as exc:
                worker_logger.error(f"Task {claim.id} token={claim.token}: heartbeat failed: {exc!r}")
                continue
            if not extended:
                worker_logger.warning(f"Task {claim.id} token={claim.token}: heartbeat updated 0 rows, lease lost")
                return

    async def save_task_outcome(self, claim: TaskClaim, result: SliceResult) -> bool:
        async with self._session_factory() as session:
            return await TasksDBInterface(session).save_task_outcome(
                claim, self._settings.WORKER_ID, result, self._settings.STORE_MODE
            )

    async def switch_task_to_retry(self, claim: TaskClaim) -> str | None:
        try:
            async with self._session_factory() as session:
                return await TasksDBInterface(session).switch_task_to_retry(claim)
        except Exception as exc:
            # The task stays running; returning it to the queue is then left to the lease (lab 4 step 5).
            worker_logger.error(f"Task {claim.id}: could not return it to the queue: {exc!r}")
            return None

    def check_fail_injection(self, claim: TaskClaim) -> None:
        """FAIL_RATE: die after processing and before storing, without cleanup, like a crashed process."""
        if self._settings.FAIL_RATE > 0 and random.random() < self._settings.FAIL_RATE:
            worker_logger.warning(f"Task {claim.id} token={claim.token}: injected failure, exiting")
            os._exit(1)

    def save_step_durations(self, durations: dict[str, float]) -> None:
        for step, seconds in durations.items():
            self._step_totals[step] += seconds
        self._tasks_measured += 1

    def build_step_averages_line(self) -> str:
        n = self._tasks_measured
        t_io = (self._step_totals["fetch"] + self._step_totals["store"]) / n
        t_cpu = self._step_totals["process"] / n

        return f"avg over {n} tasks: t_io={t_io * 1000:.1f}ms t_cpu={t_cpu * 1000:.1f}ms"

    @staticmethod
    async def _measure_step(step: str, awaitable: Awaitable[T]) -> T:
        with WORKER_TASK_DURATION.labels(step=step).time():
            return await awaitable
