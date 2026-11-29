from typing import Annotated

from fastapi import APIRouter, Depends, Path, Query, Response

from app.core.db import DBSession
from app.schemas.surgery_queue import SurgeryQueueIn, SurgeryQueueOut, SurgeryQueuePage
from app.services.surgery_queue.surgery_queue_interface import SurgeryQueueInterface
from constants import BIGINT_MAX, LIST_LIMIT_DEFAULT, LIST_LIMIT_MAX, PRIORITY_MAX, PRIORITY_MIN

router = APIRouter(prefix="/surgery-queue", tags=["surgery-queue"])


def get_surgery_queue_service(session: DBSession) -> SurgeryQueueInterface:
    return SurgeryQueueInterface(session)


SurgeryQueueServiceDep = Annotated[SurgeryQueueInterface, Depends(get_surgery_queue_service)]
EntryId = Annotated[int, Path(ge=1, le=BIGINT_MAX)]


@router.post("", status_code=201)
async def create_entry(service: SurgeryQueueServiceDep, data: SurgeryQueueIn) -> SurgeryQueueOut:
    return await service.create_entry(data)


@router.get("")
async def get_entries(
    service: SurgeryQueueServiceDep,
    limit: Annotated[int, Query(ge=1, le=LIST_LIMIT_MAX)] = LIST_LIMIT_DEFAULT,
    offset: Annotated[int, Query(ge=0, le=BIGINT_MAX)] = 0,
    priority: Annotated[int | None, Query(ge=PRIORITY_MIN, le=PRIORITY_MAX)] = None,
) -> SurgeryQueuePage:
    return await service.get_entries_page(limit, offset, priority)


@router.get("/{entry_id}")
async def get_entry(service: SurgeryQueueServiceDep, entry_id: EntryId) -> SurgeryQueueOut:
    return await service.get_entry(entry_id)


@router.put("/{entry_id}")
async def replace_entry(service: SurgeryQueueServiceDep, entry_id: EntryId, data: SurgeryQueueIn) -> SurgeryQueueOut:
    return await service.replace_entry(entry_id, data)


@router.delete("/{entry_id}", status_code=204, response_class=Response)
async def delete_entry(service: SurgeryQueueServiceDep, entry_id: EntryId) -> None:
    await service.delete_entry(entry_id)
