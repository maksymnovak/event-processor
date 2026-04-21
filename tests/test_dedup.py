"""Dedup tests for the repository layer.

The repository inserts transactions and catches `IntegrityError` so a second
write with the same `id` is silently no-op. These tests verify:
    1. Sequential duplicate insert returns `inserted=False` and leaves one row.
    2. Concurrent duplicate inserts still end with exactly one row.
    3. Summary + list reflect the single stored copy.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from sqlalchemy import func, select

from app.db import Transaction
from app.repository import get_summary, insert_idempotent, list_transactions


def _kwargs(id_: str, ts: datetime, user_id: str = "u1"):
    return dict(
        id=id_,
        user_id=user_id,
        amount=Decimal("100.00"),
        currency="EUR",
        amount_usd=Decimal("110.00"),
        rate=Decimal("1.10000000"),
        timestamp=ts,
    )


class TestSequentialDedup:
    async def test_second_insert_is_noop(self, session_factory):
        ts = datetime.now(tz=timezone.utc)

        async with session_factory() as s:
            first = await insert_idempotent(s, **_kwargs("tx-1", ts))
            await s.commit()
        assert first.inserted is True

        async with session_factory() as s:
            second = await insert_idempotent(s, **_kwargs("tx-1", ts))
            await s.commit()
        assert second.inserted is False

        async with session_factory() as s:
            count = (await s.execute(select(func.count(Transaction.id)))).scalar()
        assert count == 1

    async def test_distinct_ids_both_inserted(self, session_factory):
        ts = datetime.now(tz=timezone.utc)
        async with session_factory() as s:
            a = await insert_idempotent(s, **_kwargs("tx-a", ts))
            b = await insert_idempotent(s, **_kwargs("tx-b", ts))
            await s.commit()
        assert a.inserted and b.inserted

        async with session_factory() as s:
            count = (await s.execute(select(func.count(Transaction.id)))).scalar()
        assert count == 2


class TestRaceLoser:
    async def test_losing_racer_reports_duplicate_without_clobbering_row(self, session_factory):
        """Simulate the "I lost the race" path of an at-least-once redelivery.

        Real-world scenario: worker A committed id=tx-race first; worker B (or
        the same worker after a crash-and-redeliver) tries to insert it
        again. The second attempt must return inserted=False and must leave
        the committed row intact.

        We don't rely on true SQLite concurrency here — SQLite single-writer
        semantics can't model that faithfully. What matters is that our code
        correctly handles the IntegrityError that Postgres would raise under
        a genuine race, and that the pre-existing row survives.
        """
        ts = datetime.now(tz=timezone.utc)

        # Winner.
        async with session_factory() as s:
            r = await insert_idempotent(s, **_kwargs("tx-race", ts))
            await s.commit()
            assert r.inserted is True

        # N late-arriving redeliveries, each in its own session.
        async def late_attempt() -> bool:
            async with session_factory() as s:
                r = await insert_idempotent(s, **_kwargs("tx-race", ts))
                await s.commit()
                return r.inserted

        results = await asyncio.gather(*(late_attempt() for _ in range(4)))
        assert all(r is False for r in results)

        async with session_factory() as s:
            count = (await s.execute(select(func.count(Transaction.id)))).scalar()
        assert count == 1


class TestSummaryAndList:
    async def test_summary_only_counts_once(self, session_factory):
        ts = datetime.now(tz=timezone.utc)
        async with session_factory() as s:
            await insert_idempotent(s, **_kwargs("dup-1", ts))
            await s.commit()
        # Second insert with same id is ignored.
        async with session_factory() as s:
            r = await insert_idempotent(s, **_kwargs("dup-1", ts))
            await s.commit()
            assert r.inserted is False

        async with session_factory() as s:
            total, count = await get_summary(s, "u1")
        assert count == 1
        assert total == Decimal("110.00")

    async def test_list_respects_range_and_cursor(self, session_factory):
        # Insert 5 transactions spaced 1 hour apart.
        base = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
        async with session_factory() as s:
            for i in range(5):
                await insert_idempotent(
                    s,
                    **_kwargs(f"tx-{i}", base + timedelta(hours=i)),
                )
            await s.commit()

        async with session_factory() as s:
            page1, cursor = await list_transactions(
                s,
                user_id="u1",
                from_ts=None,
                to_ts=None,
                limit=2,
                cursor=None,
            )
        assert [t.id for t in page1] == ["tx-4", "tx-3"]
        assert cursor is not None

        async with session_factory() as s:
            page2, cursor2 = await list_transactions(
                s,
                user_id="u1",
                from_ts=None,
                to_ts=None,
                limit=2,
                cursor=cursor,
            )
        assert [t.id for t in page2] == ["tx-2", "tx-1"]
        assert cursor2 is not None

        async with session_factory() as s:
            page3, cursor3 = await list_transactions(
                s,
                user_id="u1",
                from_ts=None,
                to_ts=None,
                limit=2,
                cursor=cursor2,
            )
        assert [t.id for t in page3] == ["tx-0"]
        assert cursor3 is None  # last page

    async def test_list_filters_by_time_range(self, session_factory):
        base = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
        async with session_factory() as s:
            for i in range(5):
                await insert_idempotent(
                    s,
                    **_kwargs(f"tx-{i}", base + timedelta(hours=i)),
                )
            await s.commit()

        async with session_factory() as s:
            rows, _ = await list_transactions(
                s,
                user_id="u1",
                from_ts=base + timedelta(hours=1),
                to_ts=base + timedelta(hours=3),
                limit=100,
                cursor=None,
            )
        assert [t.id for t in rows] == ["tx-3", "tx-2", "tx-1"]
