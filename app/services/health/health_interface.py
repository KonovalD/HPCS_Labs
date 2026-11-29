from sqlalchemy.ext.asyncio import AsyncSession

from app.exceptions.base import DBUnavailableError
from app.services.db_base import DBInterfaceBase


class HealthInterface:
    """Readiness check: the service is ready only when the database answers."""

    def __init__(self, async_session: AsyncSession) -> None:
        self._db = DBInterfaceBase(async_session)

    async def get_readiness(self) -> dict[str, str]:
        try:
            await self._db.check_db_available()
        except Exception as exc:
            raise DBUnavailableError() from exc

        return {"status": "ok", "database": "ok"}
