import json
from typing import Any

from sqlalchemy import func, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import RowMapping
from sqlalchemy.orm import selectinload

from app.models.task import Task, TaskResult
from app.services.db_base import DBProcessorBase

# Lab 4 step 1: claim in one statement; SKIP LOCKED lets concurrent workers take different rows.
CLAIM_TASK_SQL = text(
    """
    UPDATE tasks SET status = 'running', worker_id = :worker_id, token = token + 1,
           lease_until = now() + make_interval(secs => :lease_seconds), attempts = attempts + 1, started_at = now()
    WHERE id = (SELECT id FROM tasks WHERE status = 'queued'
                ORDER BY created_at LIMIT 1 FOR UPDATE SKIP LOCKED)
    RETURNING id, record_id, seed, token, attempts, max_attempts
    """
)
# Lab 4 step 4: the same claim without SKIP LOCKED; waiters block on the row and then see it already running.
CLAIM_TASK_FOR_UPDATE_SQL = text(
    """
    UPDATE tasks SET status = 'running', worker_id = :worker_id, token = token + 1,
           lease_until = now() + make_interval(secs => :lease_seconds), attempts = attempts + 1, started_at = now()
    WHERE id = (SELECT id FROM tasks WHERE status = 'queued'
                ORDER BY created_at LIMIT 1 FOR UPDATE)
    RETURNING id, record_id, seed, token, attempts, max_attempts
    """
)
# Lab 4 step 3: naive claim in two statements; the UPDATE has no status check, so two workers can both take a task.
SELECT_OLDEST_QUEUED_SQL = text("SELECT id FROM tasks WHERE status = 'queued' ORDER BY created_at LIMIT 1")
MARK_TASK_RUNNING_SQL = text(
    """
    UPDATE tasks SET status = 'running', worker_id = :worker_id, token = token + 1,
           lease_until = now() + make_interval(secs => :lease_seconds), attempts = attempts + 1, started_at = now()
    WHERE id = :task_id
    RETURNING id, record_id, seed, token, attempts, max_attempts
    """
)
FINISH_TASK_NAIVE_SQL = text("UPDATE tasks SET status = 'done', finished_at = now() WHERE id = :task_id")
INSERT_TASK_RESULT_NAIVE_SQL = text(
    """
    INSERT INTO task_results (task_id, token, worker_id, result)
    VALUES (:task_id, :token, :worker_id, CAST(:result AS jsonb))
    """
)
EXTEND_LEASE_SQL = text(
    """
    UPDATE tasks SET lease_until = now() + make_interval(secs => :lease_seconds)
    WHERE id = :task_id AND token = :token AND status = 'running'
    RETURNING id
    """
)
REQUEUE_EXPIRED_SQL = text(
    """
    UPDATE tasks SET status = CASE WHEN cancel_requested_at IS NOT NULL THEN 'cancelled'
                                   WHEN attempts >= max_attempts THEN 'failed' ELSE 'queued' END,
           worker_id = NULL, lease_until = NULL,
           finished_at = CASE WHEN cancel_requested_at IS NOT NULL OR attempts >= max_attempts THEN now() END
    WHERE status = 'running' AND lease_until < now()
    RETURNING id, status, token, attempts
    """
)
FINISH_TASK_SQL = text(
    """
    UPDATE tasks SET status = 'done', finished_at = now()
    WHERE id = :task_id AND token = :token AND status = 'running'
    RETURNING id
    """
)
RETRY_TASK_SQL = text(
    """
    UPDATE tasks SET status = CASE WHEN cancel_requested_at IS NOT NULL THEN 'cancelled'
                                   WHEN attempts >= max_attempts THEN 'failed' ELSE 'queued' END,
           worker_id = NULL, lease_until = NULL,
           finished_at = CASE WHEN cancel_requested_at IS NOT NULL OR attempts >= max_attempts THEN now() END
    WHERE id = :task_id AND token = :token AND status = 'running'
    RETURNING status
    """
)

# Lab 4 step 8: graceful shutdown ran out of time; the task goes back to the queue without counting as a failure.
RETURN_TASK_SQL = text(
    """
    UPDATE tasks SET status = CASE WHEN cancel_requested_at IS NOT NULL THEN 'cancelled' ELSE 'queued' END,
           worker_id = NULL, lease_until = NULL,
           finished_at = CASE WHEN cancel_requested_at IS NOT NULL THEN now() END
    WHERE id = :task_id AND token = :token AND status = 'running'
    RETURNING status
    """
)
# Lab 4 step 10 (Д6): a queued task is cancelled at once; a running one only gets the flag its worker checks.
# SET reads the old status, so the CASEs see 'queued' / 'running' as they were before this UPDATE.
CANCEL_TASK_SQL = text(
    """
    UPDATE tasks SET cancel_requested_at = coalesce(cancel_requested_at, now()),
           status = CASE WHEN status = 'queued' THEN 'cancelled' ELSE status END,
           finished_at = CASE WHEN status = 'queued' THEN now() ELSE finished_at END
    WHERE id = :task_id AND status IN ('queued', 'running')
    RETURNING id
    """
)
CHECK_CANCEL_REQUESTED_SQL = text(
    "SELECT cancel_requested_at IS NOT NULL FROM tasks WHERE id = :task_id AND token = :token"
)
FINISH_CANCELLED_TASK_SQL = text(
    """
    UPDATE tasks SET status = 'cancelled', finished_at = now(), lease_until = NULL
    WHERE id = :task_id AND token = :token AND status = 'running'
    RETURNING id
    """
)


class TasksDBProcessor(DBProcessorBase):
    async def create_task(self, record_id: int, seed: int) -> Task:
        # result=None marks the relationship as loaded, so TaskOut can read it without a lazy load.
        return await self.save_record(Task(record_id=record_id, seed=seed, result=None))

    async def get_task(self, task_id: int) -> Task | None:
        stmt = select(Task).where(Task.id == task_id).options(selectinload(Task.result))

        return await self._async_session.scalar(stmt)

    async def get_tasks(self, limit: int, offset: int, status: str | None) -> list[Task]:
        stmt = select(Task).options(selectinload(Task.result)).order_by(Task.id).limit(limit).offset(offset)
        if status is not None:
            stmt = stmt.where(Task.status == status)

        result = await self._async_session.scalars(stmt)

        return list(result.all())

    async def get_tasks_count(self, status: str | None) -> int:
        stmt = select(func.count()).select_from(Task)
        if status is not None:
            stmt = stmt.where(Task.status == status)

        return int(await self._async_session.scalar(stmt) or 0)

    async def get_status_counts(self) -> dict[str, int]:
        stmt = select(Task.status, func.count()).group_by(Task.status)

        result = await self._async_session.execute(stmt)

        return {status: int(count) for status, count in result.all()}

    async def claim_task(self, worker_id: str, lease_seconds: float, skip_locked: bool = True) -> RowMapping | None:
        sql = CLAIM_TASK_SQL if skip_locked else CLAIM_TASK_FOR_UPDATE_SQL
        result = await self._async_session.execute(sql, {"worker_id": worker_id, "lease_seconds": lease_seconds})

        return result.mappings().one_or_none()

    async def get_oldest_queued_id(self) -> int | None:
        return await self._async_session.scalar(SELECT_OLDEST_QUEUED_SQL)

    async def switch_task_to_running(self, task_id: int, worker_id: str, lease_seconds: float) -> RowMapping | None:
        result = await self._async_session.execute(
            MARK_TASK_RUNNING_SQL, {"task_id": task_id, "worker_id": worker_id, "lease_seconds": lease_seconds}
        )

        return result.mappings().one_or_none()

    async def finish_task_naive(self, task_id: int) -> None:
        await self._async_session.execute(FINISH_TASK_NAIVE_SQL, {"task_id": task_id})

    async def save_task_result_naive(self, task_id: int, token: int, worker_id: str, result: dict[str, Any]) -> None:
        params = {"task_id": task_id, "token": token, "worker_id": worker_id, "result": json.dumps(result)}

        await self._async_session.execute(INSERT_TASK_RESULT_NAIVE_SQL, params)

    async def extend_task_lease(self, task_id: int, token: int, lease_seconds: float) -> bool:
        result = await self._async_session.execute(
            EXTEND_LEASE_SQL, {"task_id": task_id, "token": token, "lease_seconds": lease_seconds}
        )

        return result.scalar_one_or_none() is not None

    async def requeue_expired_tasks(self) -> list[RowMapping]:
        result = await self._async_session.execute(REQUEUE_EXPIRED_SQL)

        return list(result.mappings().all())

    async def finish_task(self, task_id: int, token: int) -> bool:
        result = await self._async_session.execute(FINISH_TASK_SQL, {"task_id": task_id, "token": token})

        return result.scalar_one_or_none() is not None

    async def save_task_result(self, task_id: int, token: int, worker_id: str, result: dict[str, Any]) -> None:
        stmt = (
            insert(TaskResult)
            .values(task_id=task_id, token=token, worker_id=worker_id, result=result)
            .on_conflict_do_nothing(index_elements=[TaskResult.task_id])
        )

        await self._async_session.execute(stmt)

    async def switch_task_to_retry(self, task_id: int, token: int) -> str | None:
        result = await self._async_session.execute(RETRY_TASK_SQL, {"task_id": task_id, "token": token})

        return result.scalar_one_or_none()

    async def switch_task_to_queued(self, task_id: int, token: int) -> str | None:
        result = await self._async_session.execute(RETURN_TASK_SQL, {"task_id": task_id, "token": token})

        return result.scalar_one_or_none()

    async def save_cancel_request(self, task_id: int) -> bool:
        result = await self._async_session.execute(CANCEL_TASK_SQL, {"task_id": task_id})

        return result.scalar_one_or_none() is not None

    async def check_is_cancel_requested(self, task_id: int, token: int) -> bool:
        return bool(await self._async_session.scalar(CHECK_CANCEL_REQUESTED_SQL, {"task_id": task_id, "token": token}))

    async def switch_task_to_cancelled(self, task_id: int, token: int) -> bool:
        result = await self._async_session.execute(FINISH_CANCELLED_TASK_SQL, {"task_id": task_id, "token": token})

        return result.scalar_one_or_none() is not None
