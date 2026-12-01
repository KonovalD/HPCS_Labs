from typing import Annotated

from fastapi import APIRouter, Depends

from app.core.db import DBSession
from app.services.health.health_interface import HealthInterface

router = APIRouter(tags=["health"])


def get_health_service(session: DBSession) -> HealthInterface:
    return HealthInterface(session)


HealthServiceDep = Annotated[HealthInterface, Depends(get_health_service)]


@router.get("/livez")
async def get_livez() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/healthz")
async def get_healthz(service: HealthServiceDep) -> dict[str, str]:
    return await service.get_readiness()
