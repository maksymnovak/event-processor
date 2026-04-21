"""User-scoped query endpoints: summary + paginated transactions list."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, status

from app.db import get_sessionmaker
from app.repository import get_summary, list_transactions
from app.schemas import SummaryOut, TransactionOut, TxListResponse
from sqlalchemy.ext.asyncio import AsyncSession

router = APIRouter(prefix="/users", tags=["users"])


async def _session() -> AsyncSession:
    sm = get_sessionmaker()
    async with sm() as s:
        yield s


@router.get("/{user_id}/summary", response_model=SummaryOut)
async def user_summary(
    user_id: str,
    session: Annotated[AsyncSession, Depends(_session)],
) -> SummaryOut:
    total, count = await get_summary(session, user_id)
    return SummaryOut(user_id=user_id, total_usd=total, count=count)


@router.get("/{user_id}/transactions", response_model=TxListResponse)
async def user_transactions(
    user_id: str,
    session: Annotated[AsyncSession, Depends(_session)],
    # `from` and `to` are reserved-ish words; expose them as query aliases.
    from_ts: datetime | None = Query(default=None, alias="from"),
    to_ts: datetime | None = Query(default=None, alias="to"),
    limit: int = Query(default=50, ge=1, le=200),
    cursor: str | None = Query(default=None),
) -> TxListResponse:
    if from_ts and to_ts and from_ts > to_ts:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="`from` must be <= `to`",
        )
    try:
        rows, next_cursor = await list_transactions(
            session,
            user_id=user_id,
            from_ts=from_ts,
            to_ts=to_ts,
            limit=limit,
            cursor=cursor,
        )
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))
    return TxListResponse(
        items=[
            TransactionOut(
                id=r.id,
                user_id=r.user_id,
                amount=r.amount,
                currency=r.currency,
                amount_usd=r.amount_usd,
                rate=r.rate,
                timestamp=r.timestamp,
            )
            for r in rows
        ],
        next_cursor=next_cursor,
    )
