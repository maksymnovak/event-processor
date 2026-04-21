"""Prometheus metrics.

The PDF asks for "one basic metric" - we expose a small, coherent set because
they all share the same registry and cost essentially nothing. `/metrics` on
the API speaks Prometheus text exposition format.
"""

from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram

# Dedicated registry so tests can import freely without touching the global.
registry = CollectorRegistry()

events_received_total = Counter(
    "events_received_total",
    "Transaction events accepted at the HTTP ingress.",
    registry=registry,
)

events_processed_total = Counter(
    "events_processed_total",
    "Transaction events handled by the consumer worker.",
    labelnames=("result",),  # success | duplicate | failed | dlq
    registry=registry,
)

retries_total = Counter(
    "retries_total",
    "Individual tenacity retry attempts triggered by transient failures.",
    registry=registry,
)

queue_lag = Gauge(
    "queue_lag",
    "Number of entries in the transaction stream not yet delivered "
    "to any consumer (XLEN minus last-delivered).",
    registry=registry,
)

processing_latency_seconds = Histogram(
    "processing_latency_seconds",
    "End-to-end consumer processing latency for a single event.",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
    registry=registry,
)
