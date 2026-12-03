import random

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.metrics import TASKS_QUEUED, TASKS_RUNNING
from app.exceptions.base import ConflictError, NotFoundError
from app.schemas.task import TaskOut, TaskPage
from app.services.surgery_queue.surgery_queue_interface import SurgeryQueueInterface
from app.services.tasks.tasks_db_interface import TasksDBInterface
from constants import TASK_SEED_MAX


class TasksInterface:
    """Facade for the processing task queue on the web side: create, read, status gauges."""

    def __init__(self, async_session: AsyncSession) -> None:
        self._db = TasksDBInterface(async_session)
        self._surgery_queue = SurgeryQueueInterface(async_session)

    async def create_task(self, entry_id: int) -> TaskOut:
        await self._surgery_queue.get_entry(entry_id)

        return await self._db.create_task(entry_id, random.randint(1, TASK_SEED_MAX))

    async def get_task(self, task_id: int) -> TaskOut:
        task = await self._db.get_task(task_id)

        if task is None:
            raise NotFoundError(f"Задачу з id={task_id} не знайдено")

        return task

    async def cancel_task(self, task_id: int) -> TaskOut:
        """Lab 4 step 10 (Д6): queued -> cancelled now; running -> flag, the worker stops between passes."""
        if not await self._db.save_cancel_request(task_id):
            task = await self.get_task(task_id)
            raise ConflictError(f"Задачу з id={task_id} у статусі {task.status} скасувати не можна")

        return await self.get_task(task_id)

    async def get_tasks_page(self, limit: int, offset: int, status: str | None) -> TaskPage:
        return await self._db.get_tasks_page(limit, offset, status)

    async def refresh_status_gauges(self) -> None:
        counts = await self._db.get_status_counts()

        TASKS_QUEUED.set(counts.get("queued", 0))
        TASKS_RUNNING.set(counts.get("running", 0))
