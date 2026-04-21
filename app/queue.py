"""Redis Streams helpers: producer (API) + consumer (worker).

Why Redis Streams for this scale:
    - Consumer groups with explicit XACK give us at-least-once delivery
      without writing our own bookkeeping.
    - The pending-entries-list (PEL) + XAUTOCLAIM handles "consumer crashed
      mid-message" for free - we keep every message until somebody acks.
    - One extra container. RabbitMQ / Kafka would work too but cost more
      config for no added value at 100-1k eps.

The producer is used by the FastAPI `POST /events` handler; the consumer is
used by the worker entrypoint. Both speak the same wire format:
    {
      "data": "<json-encoded TransactionEvent>",
    }
A JSON blob in a single field is the simplest forward-compatible layout.
"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass
from typing import Any

import redis.asyncio as redis

from app.config import Settings

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Shared connection helper.
# ---------------------------------------------------------------------------


def build_redis(settings: Settings) -> redis.Redis:
    """Return a single-slot Redis client. `decode_responses=True` means we
    get `str` back instead of `bytes` (easier JSON handling, tiny CPU cost)."""
    return redis.from_url(settings.redis_url, decode_responses=True)


# ---------------------------------------------------------------------------
# Producer
# ---------------------------------------------------------------------------


class StreamProducer:
    def __init__(self, client: redis.Redis, settings: Settings) -> None:
        self._client = client
        self._stream = settings.stream_name

    async def publish(self, payload: dict[str, Any]) -> str:
        """XADD the payload and return the generated stream id."""
        # `MAXLEN ~ 1_000_000` would be a natural retention policy in prod;
        # we leave the stream unbounded here because it's a local demo.
        return await self._client.xadd(
            self._stream,
            {"data": json.dumps(payload, default=str, separators=(",", ":"))},
        )


# ---------------------------------------------------------------------------
# Consumer
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class StreamMessage:
    id: str              # Redis stream entry id, e.g. "1700000000000-0"
    payload: dict[str, Any]
    delivery_count: int  # how many times this message has been delivered


class StreamConsumer:
    """Thin wrapper around XREADGROUP / XACK / XAUTOCLAIM.

    Responsibilities:
        - ensure the consumer group exists (idempotent)
        - deliver fresh messages AND reclaim stale pending ones in the same
          iteration
        - let the worker decide whether to ack (success/duplicate) or to
          route to the DLQ (poison pill).
    """

    def __init__(self, client: redis.Redis, settings: Settings) -> None:
        self._client = client
        self._stream = settings.stream_name
        self._group = settings.consumer_group
        self._dlq = settings.dlq_stream
        self._batch_size = settings.batch_size
        self._block_ms = settings.block_ms
        self._max_deliveries = settings.max_deliveries
        self._idle_ms = settings.idle_reclaim_ms
        # Stable consumer identity across restarts of the same container.
        self._consumer_name = f"{os.uname().nodename}-{os.getpid()}"
        self._autoclaim_cursor = "0-0"

    @property
    def consumer_name(self) -> str:
        return self._consumer_name

    async def ensure_group(self) -> None:
        """Create the consumer group if absent. MKSTREAM creates the stream
        itself on first boot so the worker can start before any producer has
        published anything."""
        try:
            await self._client.xgroup_create(
                name=self._stream, groupname=self._group, id="$", mkstream=True
            )
            log.info("created consumer group %s on %s", self._group, self._stream)
        except redis.ResponseError as exc:
            # BUSYGROUP means "already exists" - benign.
            if "BUSYGROUP" not in str(exc):
                raise

    async def read_batch(self) -> list[StreamMessage]:
        """Fetch up to `batch_size` messages. First tries to reclaim stale
        pending messages; then reads new ones. This means a single restarted
        worker will also drain work abandoned by crashed peers."""
        messages: list[StreamMessage] = []

        # 1) Reclaim messages pending longer than `idle_ms` (crashed peers).
        claimed = await self._client.xautoclaim(
            name=self._stream,
            groupname=self._group,
            consumername=self._consumer_name,
            min_idle_time=self._idle_ms,
            start_id=self._autoclaim_cursor,
            count=self._batch_size,
        )
        # redis-py returns (next_cursor, claimed_messages, deleted_ids).
        self._autoclaim_cursor, claimed_msgs, _ = claimed
        for entry_id, fields in claimed_msgs:
            messages.append(await self._wrap(entry_id, fields))
            if len(messages) >= self._batch_size:
                return messages

        # 2) Read fresh messages.
        remaining = self._batch_size - len(messages)
        if remaining > 0:
            resp = await self._client.xreadgroup(
                groupname=self._group,
                consumername=self._consumer_name,
                streams={self._stream: ">"},
                count=remaining,
                block=self._block_ms,
            )
            # resp is [(stream, [(id, fields), ...])] or None on timeout.
            if resp:
                for _stream, entries in resp:
                    for entry_id, fields in entries:
                        messages.append(await self._wrap(entry_id, fields))

        return messages

    async def _wrap(self, entry_id: str, fields: dict[str, str]) -> StreamMessage:
        # XPENDING tells us how many times this entry has been delivered. We
        # use it to cap retries so a permanently-failing message can't stall
        # the stream forever.
        delivery_count = 1
        try:
            pending = await self._client.xpending_range(
                name=self._stream,
                groupname=self._group,
                idle=0,
                min=entry_id,
                max=entry_id,
                count=1,
            )
            if pending:
                delivery_count = int(pending[0]["times_delivered"])
        except redis.ResponseError:
            pass

        payload = json.loads(fields.get("data", "{}"))
        return StreamMessage(id=entry_id, payload=payload, delivery_count=delivery_count)

    async def ack(self, entry_id: str) -> None:
        await self._client.xack(self._stream, self._group, entry_id)

    async def send_to_dlq(self, msg: StreamMessage, error: str) -> None:
        """Move a poison message to a parallel DLQ stream so the main stream
        keeps flowing. We include the original entry id and error so it's
        diagnosable offline."""
        await self._client.xadd(
            self._dlq,
            {
                "data": json.dumps(msg.payload, default=str, separators=(",", ":")),
                "origin_id": msg.id,
                "error": error,
                "delivery_count": str(msg.delivery_count),
            },
        )
        await self.ack(msg.id)

    async def stream_length(self) -> int:
        return int(await self._client.xlen(self._stream))

    async def delivered_count(self) -> int:
        """Best-effort "delivered but not yet acked" count for queue-lag metric."""
        try:
            info = await self._client.xpending(self._stream, self._group)
            return int(info.get("pending", 0))
        except redis.ResponseError:
            return 0

    @property
    def max_deliveries(self) -> int:
        return self._max_deliveries

    async def close(self) -> None:
        await self._client.aclose()
