from collections.abc import AsyncIterator
from typing import Annotated

from fastapi import Depends
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import settings
from constants import DB_CONNECT_TIMEOUT_SECONDS, DB_POOL_SIZE, DB_POOL_TIMEOUT_SECONDS

engine = create_async_engine(
    settings.database_url,
    pool_size=DB_POOL_SIZE,
    max_overflow=0,
    pool_timeout=DB_POOL_TIMEOUT_SECONDS,
    pool_pre_ping=True,
    connect_args={"timeout": DB_CONNECT_TIMEOUT_SECONDS},
)
session_factory = async_sessionmaker(engine, expire_on_commit=False)


async def get_db_session() -> AsyncIterator[AsyncSession]:
    async with session_factory() as session:
        yield session


DBSession = Annotated[AsyncSession, Depends(get_db_session)]
