"""Shared test fixtures.

We use an in-memory SQLite database via `aiosqlite` so the tests run without
Docker. The repository layer is dialect-agnostic (catches IntegrityError
instead of relying on ON CONFLICT), so the same code path exercises the
Postgres behaviour in production.
"""

from __future__ import annotations

import asyncio
from typing import AsyncIterator

import pytest_asyncio
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import StaticPool

from app.db import Base


@pytest_asyncio.fixture
async def engine():
    # In-memory SQLite gives each new connection its own empty DB. StaticPool
    # keeps a single underlying connection alive for the life of the engine
    # so all sessions in the test see the same rows.
    engine = create_async_engine(
        "sqlite+aiosqlite:///:memory:",
        future=True,
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield engine
    await engine.dispose()


@pytest_asyncio.fixture
async def session_factory(engine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)


@pytest_asyncio.fixture
async def session(session_factory) -> AsyncIterator[AsyncSession]:
    async with session_factory() as s:
        yield s
