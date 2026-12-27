from __future__ import annotations

import asyncio
import contextlib
import time
import uuid
from typing import Any, cast

import httpx
import structlog
from sqlalchemy import select, text, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from engine.config import Settings
from engine.db.models import DeliveryAttempt, DeliveryTask, Endpoint
from engine.metrics import (
    DELIVERIES_TOTAL,
    DELIVERY_LATENCY_SECONDS,
    DLQ_TRANSITIONS_TOTAL,
    END_TO_END_LAG_SECONDS,
    IN_FLIGHT_TASKS,
    LEASE_REAPED_TOTAL,
    RATE_LIMITED_DEFERS_TOTAL,
)
from engine.rate_limit.bucket import EndpointRateLimiter
from engine.security.signing import sign_payload
from engine.telemetry.event_bus import DeliveryEventBus
from engine.worker.backoff import compute_next_retry_delay, is_retryable_http_status
from engine.worker.circuit import EndpointCircuitManager

logger = structlog.get_logger(__name__)


class WebhookDispatcher:
    """Pull-based concurrent webhook delivery worker pool with lease recovery & DLQ."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        http_client: httpx.AsyncClient,
        rate_limiter: EndpointRateLimiter,
        settings: Settings,
        worker_id: str | None = None,
        event_bus: DeliveryEventBus | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._http = http_client
        self._limiter = rate_limiter
        self._settings = settings
        self._event_bus = event_bus
        self.worker_id = worker_id or f"wrk-{uuid.uuid4().hex[:10]}"
        self.circuits = EndpointCircuitManager(
            failure_threshold=settings.cb_failure_threshold,
            cooldown_seconds=settings.cb_cooldown_seconds,
        )

        self._stop_event = asyncio.Event()
        self._sem = asyncio.Semaphore(settings.worker_concurrency)
        self._sqlite_claim_lock = asyncio.Lock()
        self._active_tasks: set[asyncio.Task[None]] = set()
        self._poll_task: asyncio.Task[None] | None = None
        self._reaper_task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        self._stop_event.clear()
        self._poll_task = asyncio.create_task(self._poll_loop(), name=f"{self.worker_id}-poll")
        self._reaper_task = asyncio.create_task(
            self._reaper_loop(), name=f"{self.worker_id}-reaper"
        )
        logger.info("worker_started", worker_id=self.worker_id)

    async def stop(self) -> None:
        self._stop_event.set()
        for t in (self._poll_task, self._reaper_task):
            if t is not None:
                t.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await t
        if self._active_tasks:
            await asyncio.gather(*list(self._active_tasks), return_exceptions=True)
        logger.info("worker_stopped", worker_id=self.worker_id)

    async def reap_expired_leases(self) -> int:
        """Reclaim stuck in-flight tasks whose worker lease has expired."""
        now = time.time()
        async with self._session_factory() as session, session.begin():
            stmt = (
                update(DeliveryTask)
                .where(
                    DeliveryTask.status == "in_flight",
                    DeliveryTask.lease_expires_at.is_not(None),
                    DeliveryTask.lease_expires_at < now,
                )
                .values(
                    status="retrying",
                    lease_owner=None,
                    lease_expires_at=None,
                    next_attempt_at=now,
                )
            )
            result = cast(CursorResult[Any], await session.execute(stmt))
            reaped = int(result.rowcount or 0)
        if reaped > 0:
            LEASE_REAPED_TOTAL.inc(reaped)
            logger.warning("leases_reaped", count=reaped, worker_id=self.worker_id)
            if self._event_bus is not None:
                self._event_bus.publish(
                    "lease.reaped",
                    detail=f"Reclaimed {reaped} expired in_flight worker lease(s)",
                )
        return reaped

    async def _claim_due_tasks(self, limit: int) -> list[str]:
        now = time.time()
        lease_exp = now + self._settings.task_lease_seconds

        async with self._session_factory() as session:
            dialect = session.bind.dialect.name if session.bind else "sqlite"

            if dialect == "postgresql":
                async with session.begin():
                    rows = (
                        await session.execute(
                            text(
                                """
                                SELECT id FROM delivery_tasks
                                WHERE status IN ('pending', 'retrying')
                                  AND next_attempt_at <= :now
                                ORDER BY next_attempt_at ASC
                                FOR UPDATE SKIP LOCKED
                                LIMIT :limit
                                """
                            ),
                            {"now": now, "limit": limit},
                        )
                    ).fetchall()
                    task_ids = [r[0] for r in rows]
                    if not task_ids:
                        return []
                    await session.execute(
                        update(DeliveryTask)
                        .where(DeliveryTask.id.in_(task_ids))
                        .values(
                            status="in_flight",
                            lease_owner=self.worker_id,
                            lease_expires_at=lease_exp,
                        )
                    )
                    return task_ids

            # SQLite dev/test path: serialized conditional CAS claim
            async with self._sqlite_claim_lock, session.begin():
                candidate_rows = (
                    await session.execute(
                        select(DeliveryTask.id)
                        .where(
                            DeliveryTask.status.in_(("pending", "retrying")),
                            DeliveryTask.next_attempt_at <= now,
                        )
                        .order_by(DeliveryTask.next_attempt_at.asc())
                        .limit(limit)
                    )
                ).all()
                candidate_ids = [r[0] for r in candidate_rows]
                if not candidate_ids:
                    return []
                claimed: list[str] = []
                for tid in candidate_ids:
                    res = cast(
                        CursorResult[Any],
                        await session.execute(
                            update(DeliveryTask)
                            .where(
                                DeliveryTask.id == tid,
                                DeliveryTask.status.in_(("pending", "retrying")),
                            )
                            .values(
                                status="in_flight",
                                lease_owner=self.worker_id,
                                lease_expires_at=lease_exp,
                            )
                        ),
                    )
                    if (res.rowcount or 0) == 1:
                        claimed.append(tid)
                return claimed

    async def _poll_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                task_ids = await self._claim_due_tasks(limit=self._settings.worker_batch_size)
                if not task_ids:
                    await asyncio.sleep(self._settings.worker_poll_interval_sec)
                    continue

                for tid in task_ids:
                    await self._sem.acquire()
                    IN_FLIGHT_TASKS.inc()
                    t = asyncio.create_task(self._run_guarded(tid))
                    self._active_tasks.add(t)
                    t.add_done_callback(self._active_tasks.discard)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error("worker_poll_error", error=str(exc))
                await asyncio.sleep(self._settings.worker_poll_interval_sec)

    async def _reaper_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await asyncio.sleep(self._settings.reaper_interval_sec)
                await self.reap_expired_leases()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error("reaper_error", error=str(exc))

    async def _run_guarded(self, task_id: str) -> None:
        try:
            await self.deliver_task(task_id)
        finally:
            IN_FLIGHT_TASKS.dec()
            self._sem.release()

    async def _release_defer(
        self,
        task_id: str,
        defer_seconds: float,
    ) -> None:
        next_at = time.time() + max(0.02, defer_seconds)
        async with self._session_factory() as session, session.begin():
            await session.execute(
                update(DeliveryTask)
                .where(DeliveryTask.id == task_id)
                .values(
                    status="retrying",
                    next_attempt_at=next_at,
                    lease_owner=None,
                    lease_expires_at=None,
                )
            )

    async def deliver_task(self, task_id: str) -> None:
        """Execute a single leased delivery task with rate limiting, signing, retries & DLQ."""
        async with self._session_factory() as session:
            task = await session.get(DeliveryTask, task_id)
            if task is None:
                return
            endpoint = await session.get(Endpoint, task.endpoint_id)

        if endpoint is None or not endpoint.is_active:
            async with self._session_factory() as session, session.begin():
                await session.execute(
                    update(DeliveryTask)
                    .where(DeliveryTask.id == task_id)
                    .values(
                        status="dead_letter",
                        last_error="Endpoint missing or inactive",
                        lease_owner=None,
                        lease_expires_at=None,
                    )
                )
            DLQ_TRANSITIONS_TOTAL.labels(reason="endpoint_inactive").inc()
            return

        # 1. Per-endpoint circuit breaker check (does not burn attempt budget)
        allowed_cb, cb_wait = self.circuits.allow_delivery(endpoint.id)
        if not allowed_cb:
            if self._event_bus is not None:
                self._event_bus.publish(
                    "circuit.blocked",
                    tenant_id=task.tenant_id,
                    event_id=task.event_id,
                    task_id=task.id,
                    endpoint_id=endpoint.id,
                    event_type=task.event_type,
                    circuit_state=self.circuits.state_name(endpoint.id),
                    detail=f"Circuit OPEN — deferred {cb_wait:.1f}s without burning attempts",
                )
            await self._release_defer(task_id, cb_wait)
            return

        # 2. Per-endpoint distributed token-bucket rate limiter
        rl = await self._limiter.acquire(
            endpoint.id, rps=endpoint.rate_limit_rps, burst=endpoint.rate_limit_burst
        )
        if not rl.allowed:
            RATE_LIMITED_DEFERS_TOTAL.labels(endpoint_id=endpoint.id).inc()
            if self._event_bus is not None:
                self._event_bus.publish(
                    "rate_limit.deferred",
                    tenant_id=task.tenant_id,
                    event_id=task.event_id,
                    task_id=task.id,
                    endpoint_id=endpoint.id,
                    event_type=task.event_type,
                    circuit_state=self.circuits.state_name(endpoint.id),
                    detail=f"Redis Lua token bucket deferred {rl.retry_after_sec:.2f}s",
                )
            await self._release_defer(task_id, rl.retry_after_sec)
            return

        # 3. Cryptographic HMAC-SHA256 signing & HTTP delivery
        ts = int(time.time())
        body_bytes = task.payload_json.encode("utf-8")
        sig_header = sign_payload(endpoint.secret, ts, body_bytes)
        headers = {
            "Content-Type": "application/json",
            "User-Agent": "DistributedWebhookEngine/0.1",
            "X-Webhook-ID": task.event_id,
            "X-Webhook-Task-ID": task.id,
            "X-Webhook-Event-Type": task.event_type,
            "X-Webhook-Timestamp": str(ts),
            "X-Webhook-Signature": sig_header,
        }

        t0 = time.perf_counter()
        http_status: int | None = None
        retry_after_hdr: str | None = None
        error_msg: str | None = None
        success = False

        try:
            resp = await self._http.post(
                endpoint.url,
                content=body_bytes,
                headers=headers,
                timeout=self._settings.delivery_timeout_seconds,
            )
            http_status = resp.status_code
            retry_after_hdr = resp.headers.get("Retry-After")
            if 200 <= resp.status_code < 300:
                success = True
            else:
                error_msg = f"HTTP {resp.status_code}: {resp.text[:200]}"
        except httpx.HTTPError as exc:
            error_msg = f"Network error: {type(exc).__name__}: {exc}"

        latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        next_attempt_num = task.attempt_count + 1
        now = time.time()

        if success:
            self.circuits.record_success(endpoint.id)
            DELIVERIES_TOTAL.labels(outcome="success", status_class="2xx").inc()
            DELIVERY_LATENCY_SECONDS.labels(outcome="success").observe(latency_ms / 1000.0)
            END_TO_END_LAG_SECONDS.observe(max(0.0, now - task.created_at))

            async with self._session_factory() as session, session.begin():
                session.add(
                    DeliveryAttempt(
                        task_id=task.id,
                        attempt_number=next_attempt_num,
                        http_status=http_status,
                        latency_ms=latency_ms,
                        success=True,
                        attempted_at=now,
                    )
                )
                await session.execute(
                    update(DeliveryTask)
                    .where(DeliveryTask.id == task.id)
                    .values(
                        status="delivered",
                        attempt_count=next_attempt_num,
                        last_http_status=http_status,
                        last_error=None,
                        lease_owner=None,
                        lease_expires_at=None,
                        delivered_at=now,
                    )
                )
            if self._event_bus is not None:
                self._event_bus.publish(
                    "delivery.succeeded",
                    tenant_id=task.tenant_id,
                    event_id=task.event_id,
                    task_id=task.id,
                    endpoint_id=endpoint.id,
                    event_type=task.event_type,
                    http_status=http_status,
                    attempt_number=next_attempt_num,
                    latency_ms=latency_ms,
                    circuit_state=self.circuits.state_name(endpoint.id),
                    detail=f"HMAC-SHA256 verified delivery in {latency_ms:.1f} ms",
                )
            return

        # Delivery failure path
        self.circuits.record_failure(endpoint.id)
        status_class = f"{http_status // 100}xx" if http_status else "network"
        DELIVERIES_TOTAL.labels(outcome="failure", status_class=status_class).inc()
        DELIVERY_LATENCY_SECONDS.labels(outcome="failure").observe(latency_ms / 1000.0)

        retryable = http_status is None or is_retryable_http_status(http_status)
        exhausted = next_attempt_num >= task.max_attempts

        if not retryable or exhausted:
            new_status = "dead_letter"
            next_at = now
            reason = "non_retryable_4xx" if not retryable else "max_attempts_exhausted"
            DLQ_TRANSITIONS_TOTAL.labels(reason=reason).inc()
        else:
            new_status = "retrying"
            delay = compute_next_retry_delay(
                attempt_number=next_attempt_num,
                base_backoff_sec=self._settings.base_backoff_seconds,
                max_backoff_sec=self._settings.max_backoff_seconds,
                retry_after_header=retry_after_hdr,
            )
            next_at = now + delay

        async with self._session_factory() as session, session.begin():
            session.add(
                DeliveryAttempt(
                    task_id=task.id,
                    attempt_number=next_attempt_num,
                    http_status=http_status,
                    latency_ms=latency_ms,
                    success=False,
                    error_message=error_msg,
                    attempted_at=now,
                )
            )
            await session.execute(
                update(DeliveryTask)
                .where(DeliveryTask.id == task.id)
                .values(
                    status=new_status,
                    attempt_count=next_attempt_num,
                    next_attempt_at=next_at,
                    last_http_status=http_status,
                    last_error=error_msg,
                    lease_owner=None,
                    lease_expires_at=None,
                )
            )
        if self._event_bus is not None:
            delay_s = round(max(0.0, next_at - now), 2)
            self._event_bus.publish(
                "delivery.dead_letter" if new_status == "dead_letter" else "delivery.retrying",
                tenant_id=task.tenant_id,
                event_id=task.event_id,
                task_id=task.id,
                endpoint_id=endpoint.id,
                event_type=task.event_type,
                http_status=http_status,
                attempt_number=next_attempt_num,
                latency_ms=latency_ms,
                circuit_state=self.circuits.state_name(endpoint.id),
                detail=(
                    f"Moved to DLQ ({error_msg or 'exhausted'})"
                    if new_status == "dead_letter"
                    else f"Retry #{next_attempt_num} scheduled in {delay_s}s ({http_status or 'net err'})"
                ),
            )
