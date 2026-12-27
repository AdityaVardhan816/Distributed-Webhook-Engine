from __future__ import annotations

import time
from dataclasses import dataclass
from enum import StrEnum


class BreakerState(StrEnum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass
class _EndpointCircuit:
    state: BreakerState = BreakerState.CLOSED
    consecutive_failures: int = 0
    opened_at: float = 0.0
    half_open_probe_inflight: bool = False


class EndpointCircuitManager:
    """Tracks per-endpoint circuit state so dead customer URLs don't starve workers."""

    def __init__(self, failure_threshold: int = 5, cooldown_seconds: float = 15.0) -> None:
        self.failure_threshold = failure_threshold
        self.cooldown_seconds = cooldown_seconds
        self._circuits: dict[str, _EndpointCircuit] = {}

    def _get(self, endpoint_id: str) -> _EndpointCircuit:
        if endpoint_id not in self._circuits:
            self._circuits[endpoint_id] = _EndpointCircuit()
        return self._circuits[endpoint_id]

    def allow_delivery(self, endpoint_id: str) -> tuple[bool, float]:
        c = self._get(endpoint_id)
        now = time.monotonic()
        if c.state == BreakerState.CLOSED:
            return True, 0.0
        if c.state == BreakerState.OPEN:
            elapsed = now - c.opened_at
            if elapsed >= self.cooldown_seconds:
                c.state = BreakerState.HALF_OPEN
                c.half_open_probe_inflight = True
                return True, 0.0
            return False, max(0.1, self.cooldown_seconds - elapsed)
        # HALF_OPEN
        if not c.half_open_probe_inflight:
            c.half_open_probe_inflight = True
            return True, 0.0
        return False, 0.5

    def record_success(self, endpoint_id: str) -> None:
        c = self._get(endpoint_id)
        c.state = BreakerState.CLOSED
        c.consecutive_failures = 0
        c.half_open_probe_inflight = False

    def record_failure(self, endpoint_id: str) -> None:
        c = self._get(endpoint_id)
        c.consecutive_failures += 1
        c.half_open_probe_inflight = False
        if c.state == BreakerState.HALF_OPEN or c.consecutive_failures >= self.failure_threshold:
            c.state = BreakerState.OPEN
            c.opened_at = time.monotonic()

    def state_name(self, endpoint_id: str) -> str:
        return self._get(endpoint_id).state.value

    def force_open(self, endpoint_id: str) -> None:
        c = self._get(endpoint_id)
        c.state = BreakerState.OPEN
        c.opened_at = time.monotonic()
        c.half_open_probe_inflight = False

    def reset(self, endpoint_id: str) -> None:
        self.record_success(endpoint_id)

    def snapshot(self) -> dict[str, dict[str, object]]:
        now = time.monotonic()
        out: dict[str, dict[str, object]] = {}
        for eid, c in self._circuits.items():
            cooldown_rem = 0.0
            if c.state == BreakerState.OPEN:
                cooldown_rem = round(max(0.0, self.cooldown_seconds - (now - c.opened_at)), 2)
            out[eid] = {
                "state": c.state.value,
                "consecutive_failures": c.consecutive_failures,
                "cooldown_remaining_sec": cooldown_rem,
            }
        return out
