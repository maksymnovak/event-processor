"""POST /events - ingress for upstream producers.

This is the *only* durability boundary the client is aware of. Once we've
returned 202 we have XADD'd the message to Redis; everything downstream
(dedup, conversion, persistence) is the worker's problem and survives
worker restarts via the consumer-group PEL.
"""

from __future__ import annotations

import logging

from fastapi import APIRouter, HTTPException, Request, status

from app.metrics import events_received_total
from app.rates import supported_currencies
from app.schemas import EventAck, TransactionEvent

log = logging.getLogger(__name__)
router = APIRouter(tags=["events"])


@router.post(
    "/events",
    response_model=EventAck,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Accept a transaction event and enqueue it for processing.",
)
async def post_event(event: TransactionEvent, request: Request) -> EventAck:
    # Fail fast on unknown currencies before burning a queue slot. Retrying
    # an unknown currency is pointless, so we reject it at the edge.
    if event.currency not in supported_currencies():
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"unsupported currency: {event.currency}",
        )

    producer = request.app.state.producer
    stream_id = await producer.publish(event.model_dump(mode="json"))
    events_received_total.inc()
    return EventAck(id=event.id, stream_id=stream_id)
