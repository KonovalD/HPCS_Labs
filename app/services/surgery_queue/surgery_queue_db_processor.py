from sqlalchemy import delete, func, select

from app.models.surgery_queue import SurgeryQueueEntry
from app.schemas.surgery_queue import SurgeryQueueIn
from app.services.db_base import DBProcessorBase


class SurgeryQueueDBProcessor(DBProcessorBase):
    async def get_entry(self, entry_id: int) -> SurgeryQueueEntry | None:
        return await self._async_session.get(SurgeryQueueEntry, entry_id)

    async def get_entries(self, limit: int, offset: int, priority: int | None) -> list[SurgeryQueueEntry]:
        stmt = select(SurgeryQueueEntry).order_by(SurgeryQueueEntry.id).limit(limit).offset(offset)
        if priority is not None:
            stmt = stmt.where(SurgeryQueueEntry.priority == priority)

        result = await self._async_session.scalars(stmt)

        return list(result.all())

    async def get_entries_count(self, priority: int | None) -> int:
        stmt = select(func.count()).select_from(SurgeryQueueEntry)
        if priority is not None:
            stmt = stmt.where(SurgeryQueueEntry.priority == priority)

        return int(await self._async_session.scalar(stmt) or 0)

    async def create_entry(self, data: SurgeryQueueIn) -> SurgeryQueueEntry:
        return await self.save_record(SurgeryQueueEntry(**data.model_dump()))

    async def replace_entry(self, entry: SurgeryQueueEntry, data: SurgeryQueueIn) -> SurgeryQueueEntry:
        for field_name, value in data.model_dump().items():
            setattr(entry, field_name, value)

        await self._async_session.flush()

        return entry

    async def delete_entry(self, entry_id: int) -> bool:
        stmt = delete(SurgeryQueueEntry).where(SurgeryQueueEntry.id == entry_id).returning(SurgeryQueueEntry.id)

        result = await self._async_session.execute(stmt)

        return result.scalar_one_or_none() is not None
