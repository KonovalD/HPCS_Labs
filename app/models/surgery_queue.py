from datetime import date

from sqlalchemy import BigInteger, Date, Identity, SmallInteger, String
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import BaseDB
from constants import PATIENT_CODE_MAX_LENGTH, PROCEDURE_TYPE_MAX_LENGTH


class SurgeryQueueEntry(BaseDB):
    """Mirrors db/init/001_schema.sql; the schema itself is created by the SQL file."""

    __tablename__ = "surgery_queue"

    id: Mapped[int] = mapped_column(BigInteger, Identity(always=True), primary_key=True)
    patient_code: Mapped[str] = mapped_column(String(PATIENT_CODE_MAX_LENGTH))
    procedure_type: Mapped[str] = mapped_column(String(PROCEDURE_TYPE_MAX_LENGTH))
    priority: Mapped[int] = mapped_column(SmallInteger)
    queued_on: Mapped[date] = mapped_column(Date)
    expected_on: Mapped[date] = mapped_column(Date)
    status: Mapped[str] = mapped_column(String(20))
