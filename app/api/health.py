"""/health and /metrics."""

from __future__ import annotations

from fastapi import APIRouter, Request, Response, status
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import text

from app.db import get_engine
from app.metrics import registry

router = APIRouter(tags=["ops"])


@router.get("/health")
async def health(request: Request) -> dict[str, str]:
    """Minimal liveness+readiness: ping Redis and Postgres."""
    redis_ok = False
    try:
        await request.app.state.redis.ping()
        redis_ok = True
    except Exception:  # noqa: BLE001
        redis_ok = False

    db_ok = False
    try:
        engine = get_engine()
        async with engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        db_ok = True
    except Exception:  # noqa: BLE001
        db_ok = False

    payload = {
        "redis": "ok" if redis_ok else "down",
        "db": "ok" if db_ok else "down",
    }
    if not (redis_ok and db_ok):
        # 503 so k8s / docker-compose healthcheck can act on it.
        return Response(
            content=f'{{"redis":"{payload["redis"]}","db":"{payload["db"]}"}}',
            media_type="application/json",
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        )
    return payload


@router.get("/metrics")
async def metrics() -> Response:
    return Response(content=generate_latest(registry), media_type=CONTENT_TYPE_LATEST)
