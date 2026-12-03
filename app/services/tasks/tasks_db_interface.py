from sqlalchemy.ext.asyncio import AsyncSession

from app.schemas.task import ClaimMode, ExpiredTask, SliceResult, StoreMode, TaskClaim, TaskOut, TaskPage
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

    async def claim_task(self, worker_id: str, lease_seconds: float, mode: ClaimMode) -> TaskClaim | None:
        if mode == "naive":
            return await self.claim_task_naive(worker_id, lease_seconds)

        return await self.claim_task_locked(worker_id, lease_seconds, skip_locked=mode == "skip_locked")

    @DBInterfaceBase.nested_db_request
    async def claim_task_locked(self, worker_id: str, lease_seconds: float, skip_locked: bool) -> TaskClaim | None:
        row = await self._processor.claim_task(worker_id, lease_seconds, skip_locked)

        return TaskClaim.model_validate(dict(row)) if row is not None else None

    async def claim_task_naive(self, worker_id: str, lease_seconds: float) -> TaskClaim | None:
        """Lab 4 step 3: SELECT and UPDATE in separate transactions, no lock; deliberately racy."""
        task_id = await self._processor.get_oldest_queued_id()
        await self._async_session.commit()

        if task_id is None:
            return None

        row = await self._processor.switch_task_to_running(task_id, worker_id, lease_seconds)
        await self._async_session.commit()

        return TaskClaim.model_validate(dict(row)) if row is not None else None

    async def save_task_outcome(
        self, claim: TaskClaim, worker_id: str, result: SliceResult, mode: StoreMode = "idempotent",
    ) -> bool:
        if mode == "naive":
            await self.save_task_outcome_naive(claim, worker_id, result)
            return True

        return await self.save_task_outcome_idempotent(claim, worker_id, result)

    @DBInterfaceBase.nested_db_request
    async def save_task_outcome_idempotent(self, claim: TaskClaim, worker_id: str, result: SliceResult) -> bool:
        """Marks the task done and stores its result in one transaction; False if the token is stale (task lost)."""
        if not await self._processor.finish_task(claim.id, claim.token):
            return False

        await self._processor.save_task_result(claim.id, claim.token, worker_id, result.model_dump())

        return True

    @DBInterfaceBase.nested_db_request
    async def save_task_outcome_naive(self, claim: TaskClaim, worker_id: str, result: SliceResult) -> None:
        """Lab 4 step 3: no token check and a plain INSERT, so every duplicate execution leaves its own row."""
        await self._processor.finish_task_naive(claim.id)
        await self._processor.save_task_result_naive(claim.id, claim.token, worker_id, result.model_dump())

    @DBInterfaceBase.nested_db_request
    async def switch_task_to_retry(self, claim: TaskClaim) -> str | None:
        """Returns the task to the queue (or to failed after max_attempts); None if the token is stale."""
        return await self._processor.switch_task_to_retry(claim.id, claim.token)

    @DBInterfaceBase.nested_db_request
    async def extend_task_lease(self, claim: TaskClaim, lease_seconds: float) -> bool:
        """Heartbeat; False if the task no longer belongs to this claim (stale token or not running)."""
        return await self._processor.extend_task_lease(claim.id, claim.token, lease_seconds)

    @DBInterfaceBase.nested_db_request
    async def requeue_expired_tasks(self) -> list[ExpiredTask]:
        rows = await self._processor.requeue_expired_tasks()

        return [ExpiredTask.model_validate(dict(row)) for row in rows]

    @DBInterfaceBase.nested_db_request
    async def switch_task_to_queued(self, claim: TaskClaim) -> str | None:
        """Lab 4 step 8: returns an unfinished task on shutdown (cancelled if that was requested); None if stale."""
        return await self._processor.switch_task_to_queued(claim.id, claim.token)

    @DBInterfaceBase.nested_db_request
    async def save_cancel_request(self, task_id: int) -> bool:
        """Lab 4 step 10: False if the task does not exist or is already done, failed or cancelled."""
        return await self._processor.save_cancel_request(task_id)

    async def check_is_cancel_requested(self, claim: TaskClaim) -> bool:
        return await self._processor.check_is_cancel_requested(claim.id, claim.token)

    @DBInterfaceBase.nested_db_request
    async def switch_task_to_cancelled(self, claim: TaskClaim) -> bool:
        """The worker stops a task whose cancellation was requested; False if the token is stale."""
        return await self._processor.switch_task_to_cancelled(claim.id, claim.token)
