from sqlalchemy.ext.asyncio import AsyncSession

from app.schemas.surgery_queue import SurgeryQueueIn, SurgeryQueueOut, SurgeryQueuePage
from app.services.db_base import DBInterfaceBase
from app.services.surgery_queue.surgery_queue_db_processor import SurgeryQueueDBProcessor


class SurgeryQueueDBInterface(DBInterfaceBase):
    def __init__(self, async_session: AsyncSession) -> None:
        super().__init__(async_session)
        self._processor = SurgeryQueueDBProcessor(async_session)

    async def get_entry(self, entry_id: int) -> SurgeryQueueOut | None:
        entry = await self._processor.get_entry(entry_id)

        return SurgeryQueueOut.model_validate(entry) if entry is not None else None

    async def get_entries_page(self, limit: int, offset: int, priority: int | None) -> SurgeryQueuePage:
        total = await self._processor.get_entries_count(priority)

        entries = await self._processor.get_entries(limit, offset, priority)

        return SurgeryQueuePage(
            items=[SurgeryQueueOut.model_validate(entry) for entry in entries],
            total=total,
            limit=limit,
            offset=offset,
        )

    @DBInterfaceBase.nested_db_request
    async def create_entry(self, data: SurgeryQueueIn) -> SurgeryQueueOut:
        entry = await self._processor.create_entry(data)

        return SurgeryQueueOut.model_validate(entry)

    @DBInterfaceBase.nested_db_request
    async def replace_entry(self, entry_id: int, data: SurgeryQueueIn) -> SurgeryQueueOut | None:
        entry = await self._processor.get_entry(entry_id)

        if entry is None:
            return None

        entry = await self._processor.replace_entry(entry, data)

        return SurgeryQueueOut.model_validate(entry)

    @DBInterfaceBase.nested_db_request
    async def delete_entry(self, entry_id: int) -> bool:
        return await self._processor.delete_entry(entry_id)
