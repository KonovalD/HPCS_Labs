from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict

TaskStatus = Literal["queued", "running", "done", "failed", "cancelled"]
# Lab 4 steps 3-4: how the worker claims a task and stores its result.
ClaimMode = Literal["naive", "for_update", "skip_locked"]
StoreMode = Literal["naive", "idempotent"]


class SliceResult(BaseModel):
    """Result of the slice processing step: brightness window, removed pixels, stats of p' inside the window."""

    p_lo: int
    p_hi: int
    removed: int
    mean: float
    std: float


class TaskResultOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    token: int
    worker_id: str
    result: SliceResult
    created_at: datetime


class TaskOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    record_id: int
    status: TaskStatus
    seed: int
    attempts: int
    max_attempts: int
    token: int
    lease_until: datetime | None
    worker_id: str | None
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    cancel_requested_at: datetime | None
    result: TaskResultOut | None = None


class TaskPage(BaseModel):
    items: list[TaskOut]
    total: int
    limit: int
    offset: int


class TaskClaim(BaseModel):
    """The part of a claimed task row the worker needs; `token` fences every later write."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    record_id: int
    seed: int
    token: int
    attempts: int
    max_attempts: int


class ExpiredTask(BaseModel):
    """A task whose lease ran out, as returned to the queue (or moved to failed after max_attempts)."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    status: TaskStatus
    token: int
    attempts: int
