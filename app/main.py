"""FastAPI application factory.

Keeping construction in a factory lets tests swap dependencies (engine,
redis) by overriding app.state after import without needing monkeypatches
on module-level globals.
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api import events as events_api
from app.api import health as health_api
from app.api import users as users_api
from app.config import get_settings
from app.db import dispose_engine, init_db
from app.queue import StreamProducer, build_redis


def _configure_logging(level: str) -> None:
    logging.basicConfig(
        level=level.upper(),
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    _configure_logging(settings.log_level)

    # Stand up DB schema on first boot. Alembic is overkill for one table.
    await init_db()

    redis_client = build_redis(settings)
    app.state.redis = redis_client
    app.state.producer = StreamProducer(redis_client, settings)

    try:
        yield
    finally:
        await redis_client.aclose()
        await dispose_engine()


def create_app() -> FastAPI:
    app = FastAPI(
        title="event-processor",
        description="Async transaction event processing service.",
        version="0.1.0",
        lifespan=lifespan,
    )
    app.include_router(events_api.router)
    app.include_router(users_api.router)
    app.include_router(health_api.router)
    return app


app = create_app()
