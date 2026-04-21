"""Currency conversion.

In a real system this module would call a rate provider (OpenExchangeRates,
ECB, etc.) with caching + fallback. For the exercise we use a static table
and an optional failure-injection knob so we can demonstrate the retry /
backoff + no-data-loss guarantee during the interview.
"""

from __future__ import annotations

import random
import time
from decimal import ROUND_HALF_EVEN, Decimal
from threading import Lock

from app.config import get_settings


class RateUnavailable(RuntimeError):
    """Transient: rate provider is down. Caller should retry."""


class UnsupportedCurrency(ValueError):
    """Permanent: we don't know this currency. Caller should NOT retry."""


# USD-denominated rates: 1 unit of <currency> = <value> USD.
# Frozen here for determinism; tests rely on these exact numbers.
_RATE_TABLE: dict[str, Decimal] = {
    "USD": Decimal("1.00000000"),
    "EUR": Decimal("1.10000000"),
    "GBP": Decimal("1.25000000"),
    "JPY": Decimal("0.00670000"),
    "UAH": Decimal("0.02400000"),
    "PLN": Decimal("0.25000000"),
    "CAD": Decimal("0.73000000"),
    "AUD": Decimal("0.66000000"),
}


def supported_currencies() -> frozenset[str]:
    return frozenset(_RATE_TABLE)


# ---------------------------------------------------------------------------
# Tiny TTL cache. A real FX client would cache per-provider responses; we keep
# the shape so the test for "second call is a cache hit" is meaningful.
# ---------------------------------------------------------------------------

_CACHE_TTL_S = 10.0
_cache: dict[str, tuple[Decimal, float]] = {}
_cache_lock = Lock()


def _cache_get(currency: str) -> Decimal | None:
    with _cache_lock:
        entry = _cache.get(currency)
        if entry is None:
            return None
        value, expires_at = entry
        if time.monotonic() >= expires_at:
            _cache.pop(currency, None)
            return None
        return value


def _cache_put(currency: str, value: Decimal) -> None:
    with _cache_lock:
        _cache[currency] = (value, time.monotonic() + _CACHE_TTL_S)


def _clear_cache_for_tests() -> None:
    """Used by tests; not part of the public API."""
    with _cache_lock:
        _cache.clear()


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def get_rate(currency: str) -> Decimal:
    """Return USD-per-1-<currency>. Raises on unknown or (simulated) outage."""
    currency = currency.upper()
    if currency not in _RATE_TABLE:
        raise UnsupportedCurrency(currency)

    cached = _cache_get(currency)
    if cached is not None:
        return cached

    # Failure injection happens on the "upstream call" path only, so cache
    # hits don't spuriously fail. Mirrors how real providers behave.
    settings = get_settings()
    if settings.rate_failure_rate > 0 and random.random() < settings.rate_failure_rate:
        raise RateUnavailable(f"simulated outage fetching rate for {currency}")

    rate = _RATE_TABLE[currency]
    _cache_put(currency, rate)
    return rate


def convert_to_usd(amount: Decimal, currency: str) -> tuple[Decimal, Decimal]:
    """Convert `amount` of `currency` to USD.

    Returns `(amount_usd, rate_used)` so callers can persist the rate snapshot
    alongside the converted amount for auditability.
    """
    if amount <= 0:
        raise ValueError("amount must be positive")
    rate = get_rate(currency)
    # Bankers' rounding to 4 dp (money-safe) - matches DB NUMERIC(18,4).
    amount_usd = (amount * rate).quantize(Decimal("0.0001"), rounding=ROUND_HALF_EVEN)
    return amount_usd, rate
