"""Shared tenacity retry policy for transient downstream failures.

We explicitly do NOT retry on permanent errors (bad currency, validation) so
retries actually help rather than amplifying load during a real outage.
"""

from __future__ import annotations

import logging
from typing import Any

import redis.exceptions as redis_exc
from sqlalchemy.exc import DBAPIError, OperationalError
from tenacity import (
    AsyncRetrying,
    RetryCallState,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

from app.metrics import retries_total
from app.rates import RateUnavailable

log = logging.getLogger(__name__)


# Exceptions we consider transient and therefore worth retrying. Anything else
# (ValueError, UnsupportedCurrency, KeyError, ...) propagates immediately.
TRANSIENT_EXCEPTIONS: tuple[type[BaseException], ...] = (
    RateUnavailable,
    OperationalError,
    DBAPIError,
    redis_exc.ConnectionError,
    redis_exc.TimeoutError,
)


def _before_sleep(retry_state: RetryCallState) -> None:
    exc = retry_state.outcome.exception() if retry_state.outcome else None
    retries_total.inc()
    log.warning(
        "retry attempt=%d next_wait=%.2fs exc=%s",
        retry_state.attempt_number,
        retry_state.next_action.sleep if retry_state.next_action else 0.0,
        exc.__class__.__name__ if exc else "?",
    )


def transient_retry(*, attempts: int = 5) -> AsyncRetrying:
    """Build a fresh AsyncRetrying per call site.

    Short, bounded retries: this is the *inner* safety net for flaky rate
    lookups / DB blips. The *outer* safety net is the Redis Streams PEL -
    if we exhaust retries we simply don't ack, and the message is
    re-delivered later via XAUTOCLAIM.
    """
    return AsyncRetrying(
        retry=retry_if_exception_type(TRANSIENT_EXCEPTIONS),
        stop=stop_after_attempt(attempts),
        wait=wait_exponential_jitter(initial=0.2, max=5.0),
        before_sleep=_before_sleep,
        reraise=True,
    )


async def with_retry(func: Any, /, *args: Any, **kwargs: Any) -> Any:
    """Convenience wrapper: `await with_retry(fn, a, b)`."""
    async for attempt in transient_retry():
        with attempt:
            return await func(*args, **kwargs)
    # Unreachable: tenacity either returns or re-raises.
    raise RuntimeError("unreachable")
