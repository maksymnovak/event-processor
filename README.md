# event-processor

A small async transaction event processing service in Python.

- **HTTP ingress** — `POST /events` validates and enqueues `{id, user_id, amount, currency, timestamp}`.
- **Queue** — Redis Streams with a consumer group (`XREADGROUP` / `XACK`) and a pending-entries-list safety net.
- **Worker** — deduplicates by `id`, converts the amount to USD, persists to Postgres with idempotent inserts, and retries transient failures with exponential backoff + jitter.
- **Query APIs** — `GET /users/{user_id}/summary` and `GET /users/{user_id}/transactions?from=&to=&limit=&cursor=` (keyset paginated).
- **Metrics** — Prometheus text at `GET /metrics` (received, processed by result, retries, queue lag, processing latency histogram).
- **Docker Compose** — one command spins up Postgres, Redis, the API and the worker.

---

## Run it

```bash
docker compose up --build
```

Services started:

| Service | Port | Purpose |
| --- | --- | --- |
| api | 8000 | FastAPI HTTP ingress + queries |
| worker | — | Redis Streams consumer |
| postgres | 5432 | persistent store |
| redis | 6379 | queue |

### Submit an event

```bash
curl -X POST localhost:8000/events \
  -H 'content-type: application/json' \
  -d '{
    "id": "t1",
    "user_id": "u1",
    "amount": "100.00",
    "currency": "EUR",
    "timestamp": "2026-04-21T10:00:00Z"
  }'
# => {"accepted": true, "id": "t1", "stream_id": "1700000000000-0"}
```

Submitting the same `id` again is silently deduplicated:

```bash
# Same payload again
curl -X POST localhost:8000/events -H 'content-type: application/json' -d '{...same...}'
# After processing, the duplicate shows up as events_processed_total{result="duplicate"} += 1.
```

### Query

```bash
curl localhost:8000/users/u1/summary
# => {"user_id":"u1","total_usd":"110.0000","count":1}

curl 'localhost:8000/users/u1/transactions?limit=10'
# => {"items":[{...}], "next_cursor": null}

curl localhost:8000/metrics | grep -E 'events_|retries_|queue_lag'
```

### Burst it

```bash
python scripts/load_gen.py --rate 1000 --duration 10
```

---

## Tests

Unit tests for dedup + currency conversion run without Docker (they use an in-memory SQLite):

```bash
pip install -e ".[dev]"
pytest -q
```

---

## Why Redis Streams?

At ~100 eps with bursts to 1k eps this sits comfortably in the Redis Streams
sweet spot:

1. **Built-in at-least-once delivery**: consumer groups with explicit `XACK`
   give us ack semantics; any unacked message can be reclaimed via
   `XAUTOCLAIM`. We didn't need to write queue bookkeeping ourselves.
2. **Persistence via AOF**: the compose file enables `--appendonly yes`, so
   messages survive a Redis restart.
3. **Single container**: one more process to reason about. RabbitMQ or Kafka
   would give us richer routing and higher ceilings, but at this scale
   they're config we'd have to maintain for no added value.
4. **Dead-letter handling is trivial**: another stream.

If throughput needed to grow 10-100x, or retention needed to span weeks, we
would swap to Kafka/Redpanda — see the "10x load" section below.

---

## Delivery semantics: at-least-once (with exactly-once effect at storage)

The pipeline is **at-least-once** at the queue layer:

- API `POST /events` publishes to the stream (`XADD`) *before* responding `202`.
- The worker reads with `XREADGROUP` and ACKs only after a successful commit
  (or after a definitive duplicate). Any failure before ACK leaves the
  message in the pending-entries-list so it will be redelivered — to this
  worker, via `XAUTOCLAIM`, or to another group member.

End-to-end exactly-once across a queue **and** a database is only possible
with 2-phase commit or the Outbox pattern. Both are expensive and unnecessary
here because **our write is idempotent**:

- `transactions.id` is the primary key.
- The repository's `insert_idempotent` uses `INSERT` + catch `IntegrityError`,
  which works identically on Postgres and SQLite (handy for tests).
- Two workers racing on the same message → one succeeds, one catches the
  integrity error and reports `inserted=False`. Both then `XACK`.

**Net effect:** each event is persisted exactly once, even though the queue
may redeliver it several times. We consider this "effectively
exactly-once at the storage layer" — sufficient because we have no other
side effects (no email, no third-party charge) to coordinate with.

## Handling downstream failure (no event loss)

Two concentric safety nets:

1. **Inner loop — tenacity** (`app/retry.py`): `convert_to_usd` and DB
   writes retry with exponential backoff + jitter on transient exceptions
   (`RateUnavailable`, DBAPI `OperationalError`, `redis.ConnectionError`).
   Permanent errors (`UnsupportedCurrency`, validation) propagate immediately.
2. **Outer loop — Redis Streams PEL**: if inner retries exhaust, the worker
   does **not** ACK. The message stays pending. `XAUTOCLAIM` on the next
   tick rebinds it to a healthy consumer (or back to this one after
   reconnect). If delivery count exceeds `MAX_DELIVERIES` (default 8) we
   move the message to the `tx_events.dlq` stream and ACK — this is the
   only ack-without-success path, and it is logged + metered.

You can observe this by starting with `RATE_FAILURE_RATE=0.5` — the worker
logs retries, the `retries_total` counter climbs, and no event is lost.

---

## The one trade-off I made

**Static in-process FX rates** (`app/rates.py`) vs. a real rate provider.

For the exercise I hard-coded a small currency table. This keeps the service
self-contained, deterministic, and means the unit tests don't need network
or a mock server. The *shape* of the module is production-like: there is a
TTL cache, a `RateUnavailable` transient exception, an `UnsupportedCurrency`
permanent exception, and a `RATE_FAILURE_RATE` knob so the retry/backoff
path is demonstrable. Swapping this to an HTTP provider is a ~20-line
change; the worker contract does not move.

## What I would change at 10× load (~10k eps)

1. **Partition the stream**: hash `user_id` into N streams
   (`tx_events_0 … tx_events_{N-1}`) with N consumer groups. Scale worker
   replicas horizontally; Redis Streams already handles multiple consumers
   in a group, so we only add replicas.
2. **Batch DB writes**: the current path is one INSERT per message for
   simplicity. At 10× load I'd accumulate 100-500 converted rows per worker
   tick and do a multi-row `INSERT … ON CONFLICT DO NOTHING` via `asyncpg`
   directly, skipping SQLAlchemy ORM on the write path.
3. **Cache summaries**: `/users/{user_id}/summary` is hot. Add a Redis
   cache with per-user invalidation on worker commit. The cache key is
   cheap and read/write contention drops to Redis.
4. **Read replica + partitioning**: point the query APIs at a Postgres
   read replica, and partition `transactions` by `timestamp` monthly so
   pruning and index sizes stay bounded.
5. **Swap the queue** if retention grows beyond Redis RAM or we need
   multiple consumer topologies (analytics + processing). Kafka/Redpanda
   become worth their operational cost at that point.
6. **Backpressure at ingress**: currently the API will happily XADD
   forever. I would add a `MAXLEN ~` retention cap and a simple rate limit
   (token bucket per client) so a misbehaving producer can't fill RAM.

---

## Layout

```
app/
  main.py          FastAPI factory, lifespan
  config.py        Settings (pydantic-settings, env-driven)
  schemas.py       Pydantic DTOs
  db.py            Async SQLAlchemy engine + Transaction ORM
  repository.py    insert_idempotent, get_summary, list_transactions (keyset)
  queue.py         StreamProducer + StreamConsumer (redis.asyncio)
  rates.py         convert_to_usd, cache, failure injection
  retry.py         shared tenacity policy
  metrics.py       prometheus_client registry + metrics
  worker.py        consumer entry point (python -m app.worker)
  api/
    events.py      POST /events
    users.py       GET /users/{id}/summary, /transactions
    health.py      GET /health, /metrics
tests/
  test_currency.py
  test_dedup.py
scripts/
  load_gen.py
docker-compose.yml
Dockerfile
pyproject.toml
Makefile
```

## Useful commands

```bash
make install     # pip install -e ".[dev]"
make test        # pytest
make up          # docker compose up --build
make down        # docker compose down -v
make logs        # tail api + worker
make load        # scripts/load_gen.py at 500 eps for 5s
```
