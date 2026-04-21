"""Tiny burst generator for manual testing.

Usage:
    python scripts/load_gen.py --rate 500 --duration 5

It fires `rate * duration` events at the API evenly spaced. Currencies and
user_ids are sampled at random so the data is more realistic than a single
hot key. Every event has a unique id so no dedup occurs (to test dedup you
can re-run the script with `--seed 42`).
"""

from __future__ import annotations

import argparse
import asyncio
import random
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal

import httpx

CURRENCIES = ["USD", "EUR", "GBP", "JPY", "UAH", "PLN", "CAD", "AUD"]


async def _send(client: httpx.AsyncClient, url: str) -> int:
    payload = {
        "id": str(uuid.uuid4()),
        "user_id": f"u{random.randint(1, 100)}",
        "amount": str(Decimal(random.randint(1, 10_000)) / Decimal(100)),
        "currency": random.choice(CURRENCIES),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    r = await client.post(url, json=payload, timeout=5.0)
    return r.status_code


async def run(rate: int, duration: int, base_url: str, concurrency: int, seed: int | None) -> None:
    if seed is not None:
        random.seed(seed)

    total = rate * duration
    url = f"{base_url.rstrip('/')}/events"
    sem = asyncio.Semaphore(concurrency)

    sent = 0
    ok = 0
    start = time.monotonic()
    period = 1.0 / rate

    async with httpx.AsyncClient() as client:
        async def one():
            nonlocal ok
            async with sem:
                try:
                    code = await _send(client, url)
                    if 200 <= code < 300:
                        ok += 1
                except Exception:  # noqa: BLE001
                    pass

        tasks: list[asyncio.Task] = []
        for i in range(total):
            tasks.append(asyncio.create_task(one()))
            sent += 1
            # Pace by sleeping between submissions. Concurrency bounds in-
            # flight work so slow responses don't stall the clock.
            await asyncio.sleep(max(0.0, start + period * sent - time.monotonic()))
        await asyncio.gather(*tasks)

    elapsed = time.monotonic() - start
    print(f"sent={sent} ok={ok} elapsed={elapsed:.2f}s rate={sent/elapsed:.1f} req/s")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=int, default=500, help="events per second")
    ap.add_argument("--duration", type=int, default=5, help="seconds")
    ap.add_argument("--url", type=str, default="http://localhost:8000")
    ap.add_argument("--concurrency", type=int, default=64)
    ap.add_argument("--seed", type=int, default=None)
    args = ap.parse_args()
    asyncio.run(run(args.rate, args.duration, args.url, args.concurrency, args.seed))


if __name__ == "__main__":
    main()
