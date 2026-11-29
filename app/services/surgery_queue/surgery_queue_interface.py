from sqlalchemy.ext.asyncio import AsyncSession

from app.exceptions.base import NotFoundError
from app.schemas.surgery_queue import SurgeryQueueIn, SurgeryQueueOut, SurgeryQueuePage
from app.services.surgery_queue.surgery_queue_db_interface import SurgeryQueueDBInterface


class SurgeryQueueInterface:
    """Facade for the surgery queue feature: CRUD with 404 semantics."""

    def __init__(self, async_session: AsyncSession) -> None:
        self._db = SurgeryQueueDBInterface(async_session)

    async def create_entry(self, data: SurgeryQueueIn) -> SurgeryQueueOut:
        return await self._db.create_entry(data)

    async def get_entries_page(self, limit: int, offset: int, priority: int | None) -> SurgeryQueuePage:
        return await self._db.get_entries_page(limit, offset, priority)

    async def get_entry(self, entry_id: int) -> SurgeryQueueOut:
        entry = await self._db.get_entry(entry_id)

        if entry is None:
            raise NotFoundError(f"Запис черги з id={entry_id} не знайдено")

        return entry

    async def replace_entry(self, entry_id: int, data: SurgeryQueueIn) -> SurgeryQueueOut:
        entry = await self._db.replace_entry(entry_id, data)

        if entry is None:
            raise NotFoundError(f"Запис черги з id={entry_id} не знайдено")

        return entry

    async def delete_entry(self, entry_id: int) -> None:
        if not await self._db.delete_entry(entry_id):
            raise NotFoundError(f"Запис черги з id={entry_id} не знайдено")
