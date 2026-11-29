from datetime import date
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StrictInt, ValidationInfo, field_validator

from constants import PATIENT_CODE_MAX_LENGTH, PRIORITY_MAX, PRIORITY_MIN, PROCEDURE_TYPE_MAX_LENGTH

SurgeryQueueStatus = Literal["waiting", "scheduled", "done", "cancelled"]


class SurgeryQueueIn(BaseModel):
    """Request body for POST and PUT (PUT replaces every field)."""

    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")

    patient_code: Annotated[str, Field(min_length=1, max_length=PATIENT_CODE_MAX_LENGTH)]
    procedure_type: Annotated[str, Field(min_length=1, max_length=PROCEDURE_TYPE_MAX_LENGTH)]
    priority: StrictInt
    queued_on: date
    expected_on: date
    status: SurgeryQueueStatus

    @field_validator("priority")
    @classmethod
    def check_priority_range(cls, value: int) -> int:
        if not PRIORITY_MIN <= value <= PRIORITY_MAX:
            raise ValueError(f"Пріоритет має бути від {PRIORITY_MIN} до {PRIORITY_MAX}")

        return value

    @field_validator("expected_on")
    @classmethod
    def check_expected_not_before_queued(cls, value: date, info: ValidationInfo) -> date:
        queued_on = info.data.get("queued_on")
        if queued_on is not None and value < queued_on:
            raise ValueError("Очікувана дата не може бути ранішою за дату постановки в чергу")

        return value


class SurgeryQueueOut(SurgeryQueueIn):
    model_config = ConfigDict(from_attributes=True)

    id: int


class SurgeryQueuePage(BaseModel):
    items: list[SurgeryQueueOut]
    total: int
    limit: int
    offset: int
