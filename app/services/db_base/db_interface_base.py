from collections.abc import Awaitable, Callable
from functools import wraps
from typing import Concatenate, ParamSpec, TypeVar

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

P = ParamSpec("P")
R = TypeVar("R")
SelfT = TypeVar("SelfT", bound="DBInterfaceBase")


class DBInterfaceBase:
    def __init__(self, async_session: AsyncSession) -> None:
        self._async_session = async_session

    @staticmethod
    def nested_db_request(
        func: Callable[Concatenate[SelfT, P], Awaitable[R]],
    ) -> Callable[Concatenate[SelfT, P], Awaitable[R]]:
        """Runs the method in a savepoint and commits the outer transaction on success."""

        @wraps(func)
        async def wrapper(self: SelfT, *args: P.args, **kwargs: P.kwargs) -> R:
            async with self._async_session.begin_nested():
                result = await func(self, *args, **kwargs)

            await self._async_session.commit()

            return result

        return wrapper

    async def check_db_available(self) -> bool:
        await self._async_session.execute(text("SELECT 1"))

        return True
