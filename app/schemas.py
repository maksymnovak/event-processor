"""Pydantic request/response models.

Kept separate from SQLAlchemy ORM models so the transport layer can evolve
independently of the storage schema.
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator


# ISO-4217-style 3-letter uppercase code. We validate membership against the
# supported-currencies set inside the rates module rather than here so new
# currencies can be added without touching the schema.
CurrencyCode = Annotated[
    str,
    StringConstraints(min_length=3, max_length=3, pattern=r"^[A-Z]{3}$"),
]


class TransactionEvent(BaseModel):
    """An incoming event as produced by upstream systems."""

    model_config = ConfigDict(extra="forbid")

    id: Annotated[str, StringConstraints(min_length=1, max_length=128)]
    user_id: Annotated[str, StringConstraints(min_length=1, max_length=128)]
    amount: Decimal = Field(..., gt=Decimal(0))
    currency: CurrencyCode
    timestamp: datetime

    @field_validator("timestamp")
    @classmethod
    def _ensure_tzaware(cls, v: datetime) -> datetime:
        # Accept naive timestamps by assuming UTC; forbid absurd future dates.
        if v.tzinfo is None:
            v = v.replace(tzinfo=timezone.utc)
        now = datetime.now(timezone.utc)
        # 1-day clock-skew tolerance is plenty for a demo service.
        if (v - now).total_seconds() > 86_400:
            raise ValueError("timestamp is too far in the future")
        return v


class EventAck(BaseModel):
    """Response for POST /events."""

    accepted: bool = True
    id: str
    stream_id: str


class TransactionOut(BaseModel):
    id: str
    user_id: str
    amount: Decimal
    currency: str
    amount_usd: Decimal
    rate: Decimal
    timestamp: datetime


class SummaryOut(BaseModel):
    user_id: str
    total_usd: Decimal
    count: int


class TxListResponse(BaseModel):
    items: list[TransactionOut]
    next_cursor: str | None = None
