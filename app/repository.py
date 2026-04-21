"""Data-access layer.

Isolating SQL here means the FastAPI handlers and the worker stay readable
and we have a single place to reason about dedup semantics and indexes.
"""

from __future__ import annotations

import base64
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import Transaction


@dataclass(slots=True)
class InsertResult:
    inserted: bool  # False means a row with this id already existed (duplicate).


async def insert_idempotent(
    session: AsyncSession,
    *,
    id: str,
    user_id: str,
    amount: Decimal,
    currency: str,
    amount_usd: Decimal,
    rate: Decimal,
    timestamp: datetime,
) -> InsertResult:
    """Insert a transaction; silently no-op if `id` is already stored.

    We rely on the PK violation rather than `ON CONFLICT DO NOTHING` so the
    behaviour is identical across Postgres and SQLite (used by tests).
    """
    row = Transaction(
        id=id,
        user_id=user_id,
        amount=amount,
        currency=currency,
        amount_usd=amount_usd,
        rate=rate,
        timestamp=timestamp,
    )
    session.add(row)
    try:
        await session.flush()
    except IntegrityError:
        # Another worker won the race — that's expected under at-least-once.
        await session.rollback()
        return InsertResult(inserted=False)
    return InsertResult(inserted=True)


async def get_summary(session: AsyncSession, user_id: str) -> tuple[Decimal, int]:
    """Return (total_usd, count) for a user. Missing users return (0, 0)."""
    stmt = select(
        func.coalesce(func.sum(Transaction.amount_usd), 0),
        func.count(Transaction.id),
    ).where(Transaction.user_id == user_id)
    result = await session.execute(stmt)
    total, count = result.one()
    return Decimal(total), int(count)


# ---------------------------------------------------------------------------
# Pagination: cursor = base64("<iso_ts>|<id>") pointing at the *last* row
# returned. We use keyset (seek) pagination so deep pages stay O(limit).
# ---------------------------------------------------------------------------


def _to_utc(ts: datetime) -> datetime:
    """Normalise a timestamp to UTC.

    Postgres returns tz-aware datetimes; SQLite (used in tests) returns naive
    datetimes that are already stored in UTC. We treat both shapes as UTC so
    cursor values are stable regardless of backend.
    """
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def _encode_cursor(ts: datetime, id_: str) -> str:
    raw = f"{_to_utc(ts).isoformat()}|{id_}".encode()
    return base64.urlsafe_b64encode(raw).decode()


def _decode_cursor(cursor: str) -> tuple[datetime, str]:
    try:
        raw = base64.urlsafe_b64decode(cursor.encode()).decode()
        iso, id_ = raw.split("|", 1)
        return datetime.fromisoformat(iso), id_
    except Exception as exc:  # noqa: BLE001 - surface as ValueError to the router
        raise ValueError(f"invalid cursor: {cursor!r}") from exc


async def list_transactions(
    session: AsyncSession,
    *,
    user_id: str,
    from_ts: datetime | None,
    to_ts: datetime | None,
    limit: int,
    cursor: str | None,
) -> tuple[list[Transaction], str | None]:
    """Keyset pagination on `(timestamp DESC, id DESC)`.

    Returns (rows, next_cursor). `next_cursor` is `None` when the page is
    the final one.
    """
    stmt = select(Transaction).where(Transaction.user_id == user_id)

    if from_ts is not None:
        stmt = stmt.where(Transaction.timestamp >= from_ts)
    if to_ts is not None:
        stmt = stmt.where(Transaction.timestamp <= to_ts)

    if cursor:
        c_ts, c_id = _decode_cursor(cursor)
        # Strict "<" on the compound key so we never re-emit the cursor row.
        stmt = stmt.where(
            (Transaction.timestamp < c_ts)
            | ((Transaction.timestamp == c_ts) & (Transaction.id < c_id))
        )

    stmt = (
        stmt.order_by(Transaction.timestamp.desc(), Transaction.id.desc())
        # +1 to detect whether there is another page without a COUNT(*).
        .limit(limit + 1)
    )

    rows = (await session.execute(stmt)).scalars().all()
    has_more = len(rows) > limit
    rows = list(rows[:limit])

    next_cursor = None
    if has_more and rows:
        last = rows[-1]
        next_cursor = _encode_cursor(last.timestamp, last.id)
    return rows, next_cursor
