from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

EVENTS_INGESTED_TOTAL = Counter(
    "webhook_events_ingested_total",
    "Total events accepted into the transactional outbox.",
    ["event_type", "idempotent_replay"],
)

DELIVERIES_TOTAL = Counter(
    "webhook_deliveries_total",
    "Total outbound webhook delivery attempts by outcome.",
    ["outcome", "status_class"],
)

DELIVERY_LATENCY_SECONDS = Histogram(
    "webhook_delivery_latency_seconds",
    "End-to-end outbound HTTP delivery latency in seconds.",
    ["outcome"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)

END_TO_END_LAG_SECONDS = Histogram(
    "webhook_end_to_end_lag_seconds",
    "Elapsed time from event ingestion to successful delivery.",
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 15.0, 60.0),
)

DLQ_TRANSITIONS_TOTAL = Counter(
    "webhook_dlq_transitions_total",
    "Tasks moved into the Dead-Letter Queue.",
    ["reason"],
)

DLQ_REPLAYS_TOTAL = Counter(
    "webhook_dlq_replays_total",
    "DLQ tasks manually replayed by operators.",
)

RATE_LIMITED_DEFERS_TOTAL = Counter(
    "webhook_rate_limited_defers_total",
    "Deliveries deferred due to per-endpoint token bucket throttling.",
    ["endpoint_id"],
)

LEASE_REAPED_TOTAL = Counter(
    "webhook_lease_reaped_total",
    "Stuck in-flight tasks reclaimed by the crash recovery lease reaper.",
)

IN_FLIGHT_TASKS = Gauge(
    "webhook_in_flight_tasks",
    "Current count of delivery tasks actively leased by workers.",
)
