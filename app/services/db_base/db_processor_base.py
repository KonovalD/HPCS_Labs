from typing import TypeVar

from sqlalchemy.ext.asyncio import AsyncSession

from app.models.base import BaseDB

ModelT = TypeVar("ModelT", bound=BaseDB)


class DBProcessorBase:
    def __init__(self, async_session: AsyncSession) -> None:
        self._async_session = async_session

    async def save_record(self, record: ModelT) -> ModelT:
        self._async_session.add(record)

        await self._async_session.flush()

        return record
