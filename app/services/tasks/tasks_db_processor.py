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
FINISH_TASK_SQL = text(
    """
    UPDATE tasks SET status = 'done', finished_at = now()
    WHERE id = :task_id AND token = :token AND status = 'running'
    RETURNING id
    """
)
RETRY_TASK_SQL = text(
    """
    UPDATE tasks SET status = CASE WHEN attempts >= max_attempts THEN 'failed' ELSE 'queued' END,
           worker_id = NULL, lease_until = NULL,
           finished_at = CASE WHEN attempts >= max_attempts THEN now() END
    WHERE id = :task_id AND token = :token AND status = 'running'
    RETURNING status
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

    async def claim_task(self, worker_id: str, lease_seconds: float) -> RowMapping | None:
        result = await self._async_session.execute(
            CLAIM_TASK_SQL, {"worker_id": worker_id, "lease_seconds": lease_seconds}
        )

        return result.mappings().one_or_none()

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
