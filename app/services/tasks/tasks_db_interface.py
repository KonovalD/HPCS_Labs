from sqlalchemy.ext.asyncio import AsyncSession

from app.schemas.task import SliceResult, TaskClaim, TaskOut, TaskPage
from app.services.db_base import DBInterfaceBase
from app.services.tasks.tasks_db_processor import TasksDBProcessor


class TasksDBInterface(DBInterfaceBase):
    def __init__(self, async_session: AsyncSession) -> None:
        super().__init__(async_session)
        self._processor = TasksDBProcessor(async_session)

    async def get_task(self, task_id: int) -> TaskOut | None:
        task = await self._processor.get_task(task_id)

        return TaskOut.model_validate(task) if task is not None else None

    async def get_tasks_page(self, limit: int, offset: int, status: str | None) -> TaskPage:
        total = await self._processor.get_tasks_count(status)
        tasks = await self._processor.get_tasks(limit, offset, status)

        return TaskPage(items=[TaskOut.model_validate(t) for t in tasks], total=total, limit=limit, offset=offset)

    async def get_status_counts(self) -> dict[str, int]:
        return await self._processor.get_status_counts()

    @DBInterfaceBase.nested_db_request
    async def create_task(self, record_id: int, seed: int) -> TaskOut:
        task = await self._processor.create_task(record_id, seed)

        return TaskOut.model_validate(task)

    @DBInterfaceBase.nested_db_request
    async def claim_task(self, worker_id: str, lease_seconds: float) -> TaskClaim | None:
        row = await self._processor.claim_task(worker_id, lease_seconds)

        return TaskClaim.model_validate(dict(row)) if row is not None else None

    @DBInterfaceBase.nested_db_request
    async def save_task_outcome(self, claim: TaskClaim, worker_id: str, result: SliceResult) -> bool:
        """Marks the task done and stores its result in one transaction; False if the token is stale (task lost)."""
        if not await self._processor.finish_task(claim.id, claim.token):
            return False

        await self._processor.save_task_result(claim.id, claim.token, worker_id, result.model_dump())

        return True

    @DBInterfaceBase.nested_db_request
    async def switch_task_to_retry(self, claim: TaskClaim) -> str | None:
        """Returns the task to the queue (or to failed after max_attempts); None if the token is stale."""
        return await self._processor.switch_task_to_retry(claim.id, claim.token)
