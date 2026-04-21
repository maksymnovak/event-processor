"""Consumer worker.

Flow per message:
    1. Decode the TransactionEvent.
    2. Convert the amount to USD (with retry on transient rate failures).
    3. Insert idempotently into Postgres (PK violation = duplicate).
    4. XACK on success *or* duplicate (both mean "we're done with this id").
    5. On permanent failure, route to DLQ after MAX_DELIVERIES attempts.
    6. On transient failure after retries exhausted, DO NOT ack - Redis will
       redeliver the message to this or another consumer via XAUTOCLAIM.

Delivery semantics: at-least-once at the queue, idempotent at the DB, so
storage is effectively exactly-once. See README for the full rationale.
"""

from __future__ import annotations

import asyncio
import logging
import signal
import time
from datetime import datetime
from decimal import Decimal

from tenacity import RetryError

from app.config import get_settings
from app.db import dispose_engine, get_sessionmaker, init_db
from app.metrics import (
    events_processed_total,
    processing_latency_seconds,
    queue_lag,
)
from app.queue import StreamConsumer, StreamMessage, build_redis
from app.rates import RateUnavailable, UnsupportedCurrency, convert_to_usd
from app.repository import insert_idempotent
from app.retry import with_retry
from app.schemas import TransactionEvent

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Single-message handler
# ---------------------------------------------------------------------------


async def _process(msg: StreamMessage) -> str:
    """Process one message. Returns the result label for metrics
    ('success' | 'duplicate'). Raises on transient failure so the caller
    can decide whether to ack or leave pending."""
    start = time.monotonic()
    try:
        # Parse + validate. A validation error is *permanent* - surface it
        # to the caller which will DLQ the message.
        event = TransactionEvent.model_validate(msg.payload)

        # Convert with retry. Transient rate-provider failures retry in-loop
        # with exponential backoff; if they exhaust, the exception bubbles
        # up and the worker leaves the message in the PEL for redelivery.
        amount_usd, rate = await with_retry(_convert_sync, event.amount, event.currency)

        # Persist idempotently. Duplicates are not errors.
        sm = get_sessionmaker()
        async with sm() as session:
            try:
                result = await with_retry(
                    _insert,
                    session,
                    event.id,
                    event.user_id,
                    event.amount,
                    event.currency,
                    amount_usd,
                    rate,
                    event.timestamp,
                )
                await session.commit()
            except Exception:
                await session.rollback()
                raise

        return "success" if result.inserted else "duplicate"
    finally:
        processing_latency_seconds.observe(time.monotonic() - start)


async def _convert_sync(amount: Decimal, currency: str) -> tuple[Decimal, Decimal]:
    """Thin async shim so `with_retry` (which awaits) can call the sync
    `convert_to_usd`. Keeps `rates.py` free of asyncio."""
    return convert_to_usd(amount, currency)


async def _insert(session, id, user_id, amount, currency, amount_usd, rate, timestamp):
    return await insert_idempotent(
        session,
        id=id,
        user_id=user_id,
        amount=amount,
        currency=currency,
        amount_usd=amount_usd,
        rate=rate,
        timestamp=timestamp,
    )


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------


async def _handle_message(consumer: StreamConsumer, msg: StreamMessage) -> None:
    """Wrap _process with the ack / DLQ / no-ack decision tree.

    Decision tree:
        - success / duplicate: XACK
        - permanent failure (validation, unknown currency): DLQ + XACK
        - transient failure, but delivery_count > max: DLQ + XACK (poison)
        - transient failure, delivery_count <= max: no XACK (redeliver)
    """
    try:
        result = await _process(msg)
        events_processed_total.labels(result=result).inc()
        await consumer.ack(msg.id)
        return
    except (UnsupportedCurrency, ValueError) as exc:
        # Permanent - no point redelivering.
        log.error("permanent failure msg=%s: %s", msg.id, exc)
        await consumer.send_to_dlq(msg, f"permanent: {exc}")
        events_processed_total.labels(result="dlq").inc()
        return
    except RetryError as exc:
        # Transient exhausted in-loop retries. Decide ack vs redeliver.
        cause = exc.last_attempt.exception() if exc.last_attempt else exc
        log.warning(
            "transient failure msg=%s delivery=%d: %s",
            msg.id,
            msg.delivery_count,
            cause,
        )
    except Exception as exc:  # noqa: BLE001
        log.warning(
            "unexpected failure msg=%s delivery=%d: %s",
            msg.id,
            msg.delivery_count,
            exc,
        )

    # ---- we got here via a transient/unexpected exception ------------------
    if msg.delivery_count >= consumer.max_deliveries:
        log.error(
            "msg=%s exceeded max_deliveries=%d, routing to DLQ",
            msg.id,
            consumer.max_deliveries,
        )
        await consumer.send_to_dlq(msg, "max_deliveries_exceeded")
        events_processed_total.labels(result="dlq").inc()
    else:
        # NO XACK. Message stays in PEL; XAUTOCLAIM will pick it up again.
        events_processed_total.labels(result="failed").inc()


async def _sample_queue_lag(consumer: StreamConsumer) -> None:
    """Background task - keep `queue_lag` fresh without hammering Redis."""
    while True:
        try:
            pending = await consumer.delivered_count()
            queue_lag.set(float(pending))
        except Exception as exc:  # noqa: BLE001
            log.debug("queue_lag sampling failed: %s", exc)
        await asyncio.sleep(2.0)


async def run() -> None:
    settings = get_settings()
    logging.basicConfig(
        level=settings.log_level.upper(),
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )
    log.info("worker starting")

    # DB schema is created by the API on its own boot, but the worker might
    # start first depending on ordering. Idempotent create_all either way.
    await init_db()

    redis_client = build_redis(settings)
    consumer = StreamConsumer(redis_client, settings)
    await consumer.ensure_group()

    stop_event = asyncio.Event()

    def _shutdown() -> None:
        log.info("shutdown signal received")
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _shutdown)
        except NotImplementedError:
            # Windows / some containers don't support add_signal_handler.
            signal.signal(sig, lambda *_: _shutdown())

    lag_task = asyncio.create_task(_sample_queue_lag(consumer))

    try:
        while not stop_event.is_set():
            batch = await consumer.read_batch()
            if not batch:
                continue
            # Fan out within the batch. Each message is independent so we
            # can overlap rate lookups and DB writes. Errors are caught
            # inside `_handle_message`, so gather() never raises.
            await asyncio.gather(*(_handle_message(consumer, m) for m in batch))
    finally:
        log.info("worker stopping")
        lag_task.cancel()
        try:
            await lag_task
        except asyncio.CancelledError:
            pass
        await consumer.close()
        await dispose_engine()


if __name__ == "__main__":
    asyncio.run(run())
