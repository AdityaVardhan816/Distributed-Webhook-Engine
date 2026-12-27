from __future__ import annotations

import asyncio
import contextlib
import time
import uuid
from collections import deque
from collections.abc import AsyncIterator
from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True)
class LifecycleEvent:
    """Structured real-time outbox/worker lifecycle transition for SSE & telemetry."""

    id: str
    ts: float
    kind: str
    tenant_id: str | None = None
    event_id: str | None = None
    task_id: str | None = None
    endpoint_id: str | None = None
    event_type: str | None = None
    http_status: int | None = None
    attempt_number: int | None = None
    latency_ms: float | None = None
    circuit_state: str | None = None
    detail: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class DeliveryEventBus:
    """In-process pub/sub ring buffer powering real-time SSE telemetry streams."""

    def __init__(self, max_history: int = 400) -> None:
        self._history: deque[LifecycleEvent] = deque(maxlen=max_history)
        self._subscribers: set[asyncio.Queue[LifecycleEvent]] = set()
        self.counters: dict[str, int] = {
            "rate_limit_defers": 0,
            "circuit_blocks": 0,
            "leases_reaped": 0,
            "idempotent_replays": 0,
        }

    def publish(
        self,
        kind: str,
        *,
        tenant_id: str | None = None,
        event_id: str | None = None,
        task_id: str | None = None,
        endpoint_id: str | None = None,
        event_type: str | None = None,
        http_status: int | None = None,
        attempt_number: int | None = None,
        latency_ms: float | None = None,
        circuit_state: str | None = None,
        detail: str | None = None,
    ) -> LifecycleEvent:
        evt = LifecycleEvent(
            id=f"log_{uuid.uuid4().hex[:12]}",
            ts=time.time(),
            kind=kind,
            tenant_id=tenant_id,
            event_id=event_id,
            task_id=task_id,
            endpoint_id=endpoint_id,
            event_type=event_type,
            http_status=http_status,
            attempt_number=attempt_number,
            latency_ms=latency_ms,
            circuit_state=circuit_state,
            detail=detail,
        )
        self._history.append(evt)

        if kind == "rate_limit.deferred":
            self.counters["rate_limit_defers"] += 1
        elif kind == "circuit.blocked":
            self.counters["circuit_blocks"] += 1
        elif kind == "lease.reaped":
            self.counters["leases_reaped"] += 1
        elif kind == "event.idempotent_replay":
            self.counters["idempotent_replays"] += 1

        for q in list(self._subscribers):
            if q.full():
                with contextlib.suppress(asyncio.QueueEmpty):
                    q.get_nowait()
            with contextlib.suppress(asyncio.QueueFull):
                q.put_nowait(evt)
        return evt

    def recent(self, limit: int = 80) -> list[dict[str, Any]]:
        items = list(self._history)[-max(1, limit) :]
        items.reverse()
        return [item.to_dict() for item in items]

    async def subscribe(self, replay_last: int = 20) -> AsyncIterator[LifecycleEvent]:
        q: asyncio.Queue[LifecycleEvent] = asyncio.Queue(maxsize=256)
        backlog = list(self._history)[-replay_last:] if replay_last > 0 else []
        for item in backlog:
            q.put_nowait(item)
        self._subscribers.add(q)
        try:
            while True:
                evt = await q.get()
                yield evt
        finally:
            self._subscribers.discard(q)
