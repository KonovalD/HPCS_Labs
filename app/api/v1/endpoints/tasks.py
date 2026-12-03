from typing import Annotated

from fastapi import APIRouter, Depends, Path, Query

from app.core.db import DBSession
from app.schemas.task import TaskOut, TaskPage, TaskStatus
from app.services.tasks.tasks_interface import TasksInterface
from constants import BIGINT_MAX, LIST_LIMIT_DEFAULT, LIST_LIMIT_MAX

router = APIRouter(tags=["tasks"])


def get_tasks_service(session: DBSession) -> TasksInterface:
    return TasksInterface(session)


TasksServiceDep = Annotated[TasksInterface, Depends(get_tasks_service)]
EntryId = Annotated[int, Path(ge=1, le=BIGINT_MAX)]
TaskId = Annotated[int, Path(ge=1, le=BIGINT_MAX)]


@router.post("/surgery-queue/{entry_id}/tasks", status_code=202)
async def create_task(service: TasksServiceDep, entry_id: EntryId) -> TaskOut:
    return await service.create_task(entry_id)


@router.get("/tasks")
async def get_tasks(
    service: TasksServiceDep,
    limit: Annotated[int, Query(ge=1, le=LIST_LIMIT_MAX)] = LIST_LIMIT_DEFAULT,
    offset: Annotated[int, Query(ge=0, le=BIGINT_MAX)] = 0,
    status: TaskStatus | None = None,
) -> TaskPage:
    return await service.get_tasks_page(limit, offset, status)


@router.get("/tasks/{task_id}")
async def get_task(service: TasksServiceDep, task_id: TaskId) -> TaskOut:
    return await service.get_task(task_id)


@router.delete("/tasks/{task_id}")
async def cancel_task(service: TasksServiceDep, task_id: TaskId) -> TaskOut:
    return await service.cancel_task(task_id)
