from __future__ import annotations

import asyncio
import json
import secrets
import time
import uuid
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Header, HTTPException, Query, Request, Response
from fastapi.responses import PlainTextResponse, StreamingResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from engine.config import Settings
from engine.db.models import DeliveryAttempt, DeliveryTask, Endpoint, Event
from engine.metrics import DLQ_REPLAYS_TOTAL, EVENTS_INGESTED_TOTAL
from engine.schemas import (
    DeliveryAttemptResponse,
    DeliveryTaskResponse,
    DLQReplayRequest,
    DLQReplayResponse,
    EndpointCreateRequest,
    EndpointRateLimitUpdateRequest,
    EndpointResponse,
    EventIngestRequest,
    EventIngestResponse,
    SandboxEnsureRequest,
    SignatureVerifyRequest,
    SignatureVerifyResponse,
    TaskDetailResponse,
)
from engine.security.signing import WebhookSignatureError, sign_payload, verify_webhook_signature
from engine.telemetry.event_bus import DeliveryEventBus

router = APIRouter()


def _event_bus(request: Request) -> DeliveryEventBus | None:
    bus: DeliveryEventBus | None = getattr(request.app.state, "event_bus", None)
    return bus


def _session_factory(request: Request) -> async_sessionmaker[AsyncSession]:
    sf: async_sessionmaker[AsyncSession] = request.app.state.session_factory
    return sf


def _settings(request: Request) -> Settings:
    s: Settings = request.app.state.settings
    return s


def _to_endpoint_resp(ep: Endpoint) -> EndpointResponse:
    return EndpointResponse(
        id=ep.id,
        tenant_id=ep.tenant_id,
        url=ep.url,
        secret=ep.secret,
        event_types=json.loads(ep.event_types_json),
        rate_limit_rps=ep.rate_limit_rps,
        rate_limit_burst=ep.rate_limit_burst,
        is_active=ep.is_active,
        created_at=ep.created_at,
    )


def _to_task_resp(t: DeliveryTask) -> DeliveryTaskResponse:
    return DeliveryTaskResponse(
        id=t.id,
        event_id=t.event_id,
        endpoint_id=t.endpoint_id,
        tenant_id=t.tenant_id,
        event_type=t.event_type,
        status=t.status,  # type: ignore[arg-type]
        attempt_count=t.attempt_count,
        max_attempts=t.max_attempts,
        next_attempt_at=t.next_attempt_at,
        last_http_status=t.last_http_status,
        last_error=t.last_error,
        created_at=t.created_at,
        delivered_at=t.delivered_at,
    )


@router.get("/health/live")
async def health_live() -> dict[str, str]:
    return {"status": "alive"}


@router.get("/health/ready")
async def health_ready(request: Request) -> dict[str, Any]:
    sf = _session_factory(request)
    db_ok = True
    try:
        async with sf() as session:
            await session.execute(select(1))
    except Exception:
        db_ok = False
    dispatcher = getattr(request.app.state, "dispatcher", None)
    return {
        "status": "ready" if db_ok else "degraded",
        "database": db_ok,
        "worker_id": dispatcher.worker_id if dispatcher else None,
    }


@router.get("/metrics")
async def prometheus_metrics() -> PlainTextResponse:
    return PlainTextResponse(generate_latest().decode("utf-8"), media_type=CONTENT_TYPE_LATEST)


@router.post("/v1/endpoints", response_model=EndpointResponse, status_code=201)
async def create_endpoint(request: Request, body: EndpointCreateRequest) -> EndpointResponse:
    sf = _session_factory(request)
    secret = body.secret or f"whsec_{secrets.token_hex(24)}"
    ep = Endpoint(
        id=f"ep_{uuid.uuid4().hex[:20]}",
        tenant_id=body.tenant_id,
        url=str(body.url),
        secret=secret,
        event_types_json=json.dumps(body.event_types),
        rate_limit_rps=body.rate_limit_rps,
        rate_limit_burst=body.rate_limit_burst,
        is_active=True,
        created_at=time.time(),
    )
    async with sf() as session, session.begin():
        session.add(ep)
    return _to_endpoint_resp(ep)


@router.get("/v1/endpoints", response_model=list[EndpointResponse])
async def list_endpoints(
    request: Request,
    tenant_id: str | None = Query(default=None),
) -> list[EndpointResponse]:
    sf = _session_factory(request)
    stmt = select(Endpoint).order_by(Endpoint.created_at.desc())
    if tenant_id:
        stmt = stmt.where(Endpoint.tenant_id == tenant_id)
    async with sf() as session:
        rows = (await session.scalars(stmt)).all()
    return [_to_endpoint_resp(ep) for ep in rows]


@router.post("/v1/events", response_model=EventIngestResponse, status_code=202)
async def ingest_event(
    request: Request,
    body: EventIngestRequest,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> EventIngestResponse:
    """Atomically store Event and fan-out Outbox DeliveryTasks with strict idempotency."""
    sf = _session_factory(request)
    cfg = _settings(request)
    now = time.time()

    async def _fetch_existing(session: AsyncSession, key: str) -> EventIngestResponse | None:
        existing = await session.scalar(
            select(Event).where(
                Event.tenant_id == body.tenant_id,
                Event.idempotency_key == key,
            )
        )
        if existing is None:
            return None
        task_ids = list(
            (
                await session.scalars(
                    select(DeliveryTask.id).where(DeliveryTask.event_id == existing.id)
                )
            ).all()
        )
        EVENTS_INGESTED_TOTAL.labels(
            event_type=existing.event_type, idempotent_replay="true"
        ).inc()
        response.headers["X-Idempotent-Replay"] = "true"
        bus = _event_bus(request)
        if bus is not None:
            bus.publish(
                "event.idempotent_replay",
                tenant_id=existing.tenant_id,
                event_id=existing.id,
                event_type=existing.event_type,
                detail=f"Idempotency-Key={key!r} returned cached 202 ({len(task_ids)} tasks)",
            )
        return EventIngestResponse(
            event_id=existing.id,
            tenant_id=existing.tenant_id,
            event_type=existing.event_type,
            idempotency_key=key,
            idempotent_replay=True,
            dispatched_task_ids=task_ids,
        )

    if idempotency_key:
        async with sf() as session:
            replay = await _fetch_existing(session, idempotency_key)
            if replay is not None:
                return replay

    event_id = f"evt_{uuid.uuid4().hex[:20]}"
    envelope = json.dumps(
        {
            "event_id": event_id,
            "tenant_id": body.tenant_id,
            "event_type": body.event_type,
            "created_at": now,
            "data": body.payload,
        }
    )

    try:
        task_ids: list[str] = []
        async with sf() as session, session.begin():
            evt = Event(
                id=event_id,
                tenant_id=body.tenant_id,
                event_type=body.event_type,
                idempotency_key=idempotency_key,
                payload_json=envelope,
                created_at=now,
            )
            session.add(evt)

            endpoints = (
                await session.scalars(
                    select(Endpoint).where(
                        Endpoint.tenant_id == body.tenant_id,
                        Endpoint.is_active.is_(True),
                    )
                )
            ).all()

            for ep in endpoints:
                subscribed: list[str] = json.loads(ep.event_types_json)
                if "*" in subscribed or body.event_type in subscribed:
                    tid = f"tsk_{uuid.uuid4().hex[:20]}"
                    session.add(
                        DeliveryTask(
                            id=tid,
                            event_id=event_id,
                            endpoint_id=ep.id,
                            tenant_id=body.tenant_id,
                            event_type=body.event_type,
                            payload_json=envelope,
                            status="pending",
                            attempt_count=0,
                            max_attempts=cfg.max_delivery_attempts,
                            next_attempt_at=now,
                            created_at=now,
                        )
                    )
                    task_ids.append(tid)

        EVENTS_INGESTED_TOTAL.labels(
            event_type=body.event_type, idempotent_replay="false"
        ).inc()
        response.headers["X-Idempotent-Replay"] = "false"
        bus = _event_bus(request)
        if bus is not None:
            bus.publish(
                "event.ingested",
                tenant_id=body.tenant_id,
                event_id=event_id,
                event_type=body.event_type,
                detail=f"Atomic Outbox persisted Event + {len(task_ids)} DeliveryTask(s)",
            )
        return EventIngestResponse(
            event_id=event_id,
            tenant_id=body.tenant_id,
            event_type=body.event_type,
            idempotency_key=idempotency_key,
            idempotent_replay=False,
            dispatched_task_ids=task_ids,
        )

    except IntegrityError:
        if idempotency_key:
            async with sf() as session:
                replay = await _fetch_existing(session, idempotency_key)
                if replay is not None:
                    return replay
        raise


@router.get("/v1/events/{event_id}/tasks", response_model=list[DeliveryTaskResponse])
async def get_event_tasks(request: Request, event_id: str) -> list[DeliveryTaskResponse]:
    sf = _session_factory(request)
    async with sf() as session:
        rows = (
            await session.scalars(
                select(DeliveryTask)
                .where(DeliveryTask.event_id == event_id)
                .order_by(DeliveryTask.created_at.asc())
            )
        ).all()
    return [_to_task_resp(t) for t in rows]


@router.get("/v1/tasks/{task_id}/attempts", response_model=list[DeliveryAttemptResponse])
async def get_task_attempts(request: Request, task_id: str) -> list[DeliveryAttemptResponse]:
    sf = _session_factory(request)
    async with sf() as session:
        rows = (
            await session.scalars(
                select(DeliveryAttempt)
                .where(DeliveryAttempt.task_id == task_id)
                .order_by(DeliveryAttempt.attempt_number.asc())
            )
        ).all()
    return [
        DeliveryAttemptResponse(
            id=a.id,
            task_id=a.task_id,
            attempt_number=a.attempt_number,
            http_status=a.http_status,
            latency_ms=a.latency_ms,
            success=a.success,
            error_message=a.error_message,
            attempted_at=a.attempted_at,
        )
        for a in rows
    ]


@router.get("/v1/dlq", response_model=list[DeliveryTaskResponse])
async def list_dlq_tasks(
    request: Request,
    tenant_id: str | None = Query(default=None),
    endpoint_id: str | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=500),
) -> list[DeliveryTaskResponse]:
    sf = _session_factory(request)
    stmt = (
        select(DeliveryTask)
        .where(DeliveryTask.status == "dead_letter")
        .order_by(DeliveryTask.created_at.desc())
        .limit(limit)
    )
    if tenant_id:
        stmt = stmt.where(DeliveryTask.tenant_id == tenant_id)
    if endpoint_id:
        stmt = stmt.where(DeliveryTask.endpoint_id == endpoint_id)
    async with sf() as session:
        rows = (await session.scalars(stmt)).all()
    return [_to_task_resp(t) for t in rows]


@router.post("/v1/dlq/replay", response_model=DLQReplayResponse)
async def replay_dlq_tasks(request: Request, body: DLQReplayRequest) -> DLQReplayResponse:
    sf = _session_factory(request)
    now = time.time()
    async with sf() as session, session.begin():
        rows = (
            await session.scalars(
                select(DeliveryTask.id).where(
                    DeliveryTask.id.in_(body.task_ids),
                    DeliveryTask.status == "dead_letter",
                )
            )
        ).all()
        repayable = list(rows)
        if repayable:
            await session.execute(
                update(DeliveryTask)
                .where(DeliveryTask.id.in_(repayable))
                .values(
                    status="pending",
                    attempt_count=0,
                    next_attempt_at=now,
                    lease_owner=None,
                    lease_expires_at=None,
                )
            )
    if repayable:
        DLQ_REPLAYS_TOTAL.inc(len(repayable))
        bus = _event_bus(request)
        if bus is not None:
            bus.publish("dlq.replayed", detail=f"Replayed {len(repayable)} DLQ task(s)")
    return DLQReplayResponse(replayed_count=len(repayable), task_ids=repayable)


@router.post("/v1/endpoints/{endpoint_id}/dlq/replay", response_model=DLQReplayResponse)
async def replay_endpoint_dlq(request: Request, endpoint_id: str) -> DLQReplayResponse:
    sf = _session_factory(request)
    now = time.time()
    async with sf() as session, session.begin():
        ep = await session.get(Endpoint, endpoint_id)
        if ep is None:
            raise HTTPException(status_code=404, detail="Endpoint not found")
        repayable = list(
            (
                await session.scalars(
                    select(DeliveryTask.id).where(
                        DeliveryTask.endpoint_id == endpoint_id,
                        DeliveryTask.status == "dead_letter",
                    )
                )
            ).all()
        )
        if repayable:
            await session.execute(
                update(DeliveryTask)
                .where(DeliveryTask.id.in_(repayable))
                .values(
                    status="pending",
                    attempt_count=0,
                    next_attempt_at=now,
                    lease_owner=None,
                    lease_expires_at=None,
                )
            )
    if repayable:
        DLQ_REPLAYS_TOTAL.inc(len(repayable))
        bus = _event_bus(request)
        if bus is not None:
            bus.publish(
                "dlq.replayed",
                endpoint_id=endpoint_id,
                tenant_id=ep.tenant_id,
                detail=f"Bulk replayed {len(repayable)} DLQ task(s) for endpoint",
            )
    return DLQReplayResponse(replayed_count=len(repayable), task_ids=repayable)


@router.get("/v1/stats")
async def get_engine_stats(request: Request) -> dict[str, Any]:
    sf = _session_factory(request)
    async with sf() as session:
        event_count = int(await session.scalar(select(func.count(Event.id))) or 0)
        ep_count = int(await session.scalar(select(func.count(Endpoint.id))) or 0)
        grouped = (
            await session.execute(
                select(DeliveryTask.status, func.count(DeliveryTask.id)).group_by(
                    DeliveryTask.status
                )
            )
        ).all()
        status_counts: dict[str, int] = {
            "pending": 0,
            "in_flight": 0,
            "retrying": 0,
            "delivered": 0,
            "dead_letter": 0,
        }
        for st, cnt in grouped:
            status_counts[str(st)] = int(cnt)

        att_total = int(await session.scalar(select(func.count(DeliveryAttempt.id))) or 0)
        att_ok = int(
            await session.scalar(
                select(func.count(DeliveryAttempt.id)).where(DeliveryAttempt.success.is_(True))
            )
            or 0
        )
        avg_lat_val = await session.scalar(select(func.avg(DeliveryAttempt.latency_ms)))
        avg_lat = round(float(avg_lat_val), 2) if avg_lat_val is not None else 0.0
        recent_lats = list(
            (
                await session.scalars(
                    select(DeliveryAttempt.latency_ms)
                    .order_by(DeliveryAttempt.id.desc())
                    .limit(200)
                )
            ).all()
        )
        p95_lat = 0.0
        if recent_lats:
            s_lats = sorted(float(x) for x in recent_lats)
            p95_lat = round(s_lats[min(len(s_lats) - 1, int(round(0.95 * (len(s_lats) - 1))))], 2)

    dispatcher = getattr(request.app.state, "dispatcher", None)
    bus = _event_bus(request)
    sandbox_stats = getattr(request.app.state, "sandbox_stats", None)
    sandbox_behavior = getattr(request.app.state, "sandbox_behavior", None)

    return {
        "events_total": event_count,
        "endpoints_total": ep_count,
        "tasks_total": sum(status_counts.values()),
        "status_counts": status_counts,
        "attempts_total": att_total,
        "attempts_success": att_ok,
        "attempts_failure": max(0, att_total - att_ok),
        "avg_latency_ms": avg_lat,
        "p95_latency_ms": p95_lat,
        "worker_id": dispatcher.worker_id if dispatcher else None,
        "circuits": dispatcher.circuits.snapshot() if dispatcher else {},
        "bus_counters": dict(bus.counters) if bus else {},
        "sandbox_stats": dict(sandbox_stats) if sandbox_stats else None,
        "sandbox_mode": sandbox_behavior.mode if sandbox_behavior else "healthy",
    }


@router.get("/v1/tasks", response_model=list[TaskDetailResponse])
async def list_tasks(
    request: Request,
    status: str | None = Query(default=None),
    tenant_id: str | None = Query(default=None),
    endpoint_id: str | None = Query(default=None),
    limit: int = Query(default=60, ge=1, le=300),
) -> list[TaskDetailResponse]:
    sf = _session_factory(request)
    stmt = select(DeliveryTask).order_by(DeliveryTask.created_at.desc()).limit(limit)
    if status:
        stmt = stmt.where(DeliveryTask.status == status)
    if tenant_id:
        stmt = stmt.where(DeliveryTask.tenant_id == tenant_id)
    if endpoint_id:
        stmt = stmt.where(DeliveryTask.endpoint_id == endpoint_id)

    async with sf() as session:
        tasks = list((await session.scalars(stmt)).all())
        eps = list((await session.scalars(select(Endpoint))).all())
    ep_urls = {ep.id: ep.url for ep in eps}

    return [
        TaskDetailResponse(
            id=t.id,
            event_id=t.event_id,
            endpoint_id=t.endpoint_id,
            endpoint_url=ep_urls.get(t.endpoint_id),
            tenant_id=t.tenant_id,
            event_type=t.event_type,
            status=t.status,  # type: ignore[arg-type]
            attempt_count=t.attempt_count,
            max_attempts=t.max_attempts,
            next_attempt_at=t.next_attempt_at,
            last_http_status=t.last_http_status,
            last_error=t.last_error,
            created_at=t.created_at,
            delivered_at=t.delivered_at,
            lease_owner=t.lease_owner,
            lease_expires_at=t.lease_expires_at,
            payload_json=t.payload_json,
        )
        for t in tasks
    ]


@router.get("/v1/events/recent")
async def get_recent_lifecycle_events(
    request: Request,
    limit: int = Query(default=60, ge=1, le=200),
) -> list[dict[str, Any]]:
    bus = _event_bus(request)
    if bus is None:
        return []
    return bus.recent(limit=limit)


@router.get("/v1/events/stream")
async def stream_lifecycle_events(request: Request) -> StreamingResponse:
    bus = _event_bus(request)

    async def event_gen() -> AsyncIterator[str]:
        if bus is None:
            yield 'data: {"kind": "stream.unavailable"}\n\n'
            return
        sub = bus.subscribe(replay_last=15)
        aiter = sub.__aiter__()
        try:
            while True:
                if await request.is_disconnected():
                    break
                try:
                    evt = await asyncio.wait_for(aiter.__anext__(), timeout=12.0)
                    yield f"data: {json.dumps(evt.to_dict())}\n\n"
                except TimeoutError:
                    yield ": keepalive\n\n"
        except asyncio.CancelledError:
            return
        finally:
            await aiter.aclose()  # type: ignore[attr-defined]

    return StreamingResponse(
        event_gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.post("/v1/sandbox/ensure", response_model=list[EndpointResponse])
async def ensure_sandbox_endpoints(
    request: Request,
    body: SandboxEnsureRequest | None = None,
) -> list[EndpointResponse]:
    sf = _session_factory(request)
    req_base = body.base_url.rstrip("/") if (body and body.base_url) else str(request.base_url).rstrip("/")
    target_url = f"{req_base}/sandbox/webhook"
    include_throttled = body.include_throttled if body else True
    demo_secret = "whsec_live_sandbox_demo_key_9988"

    async with sf() as session, session.begin():
        existing = list(
            (
                await session.scalars(
                    select(Endpoint).where(Endpoint.tenant_id.in_(("acme", "partner_throttled")))
                )
            ).all()
        )
        by_tenant = {ep.tenant_id: ep for ep in existing}
        created: list[Endpoint] = list(existing)

        if "acme" not in by_tenant:
            ep_primary = Endpoint(
                id=f"ep_{uuid.uuid4().hex[:20]}",
                tenant_id="acme",
                url=target_url,
                secret=demo_secret,
                event_types_json='["*"]',
                rate_limit_rps=12.0,
                rate_limit_burst=15,
                is_active=True,
                created_at=time.time(),
            )
            session.add(ep_primary)
            created.append(ep_primary)

        if include_throttled and "partner_throttled" not in by_tenant:
            ep_throttled = Endpoint(
                id=f"ep_{uuid.uuid4().hex[:20]}",
                tenant_id="partner_throttled",
                url=target_url,
                secret=demo_secret,
                event_types_json='["*"]',
                rate_limit_rps=2.0,
                rate_limit_burst=2,
                is_active=True,
                created_at=time.time(),
            )
            session.add(ep_throttled)
            created.append(ep_throttled)

    return [_to_endpoint_resp(ep) for ep in created]


@router.post("/v1/endpoints/{endpoint_id}/rate-limit", response_model=EndpointResponse)
async def update_endpoint_rate_limit(
    request: Request,
    endpoint_id: str,
    body: EndpointRateLimitUpdateRequest,
) -> EndpointResponse:
    sf = _session_factory(request)
    async with sf() as session, session.begin():
        ep = await session.get(Endpoint, endpoint_id)
        if ep is None:
            raise HTTPException(status_code=404, detail="Endpoint not found")
        ep.rate_limit_rps = body.rate_limit_rps
        ep.rate_limit_burst = body.rate_limit_burst
    return _to_endpoint_resp(ep)


@router.post("/v1/endpoints/{endpoint_id}/circuit/open")
async def force_open_circuit(request: Request, endpoint_id: str) -> dict[str, Any]:
    dispatcher = getattr(request.app.state, "dispatcher", None)
    if dispatcher is None:
        raise HTTPException(status_code=400, detail="Dispatcher unavailable")
    dispatcher.circuits.force_open(endpoint_id)
    bus = _event_bus(request)
    if bus is not None:
        bus.publish(
            "circuit.opened",
            endpoint_id=endpoint_id,
            circuit_state="open",
            detail="Operator forced circuit OPEN — noisy-neighbor isolated",
        )
    return {"endpoint_id": endpoint_id, "circuit": dispatcher.circuits.snapshot().get(endpoint_id)}


@router.post("/v1/endpoints/{endpoint_id}/circuit/reset")
async def reset_circuit(request: Request, endpoint_id: str) -> dict[str, Any]:
    dispatcher = getattr(request.app.state, "dispatcher", None)
    if dispatcher is None:
        raise HTTPException(status_code=400, detail="Dispatcher unavailable")
    dispatcher.circuits.reset(endpoint_id)
    bus = _event_bus(request)
    if bus is not None:
        bus.publish(
            "circuit.closed",
            endpoint_id=endpoint_id,
            circuit_state="closed",
            detail="Operator reset circuit to CLOSED",
        )
    return {"endpoint_id": endpoint_id, "circuit": dispatcher.circuits.snapshot().get(endpoint_id)}


@router.post("/v1/chaos/simulate-crash-lease")
async def simulate_crashed_worker_lease(
    request: Request,
    tenant_id: str = Query(default="acme"),
) -> dict[str, Any]:
    """Create a delivery task stuck in_flight with an expired lease to demonstrate crash recovery."""
    sf = _session_factory(request)
    now = time.time()
    event_id = f"evt_{uuid.uuid4().hex[:20]}"
    task_id = f"tsk_{uuid.uuid4().hex[:20]}"
    crashed_worker = f"wrk-sigkill-{uuid.uuid4().hex[:6]}"
    envelope = json.dumps(
        {
            "event_id": event_id,
            "tenant_id": tenant_id,
            "event_type": "order.crash_recovery_test",
            "created_at": now,
            "data": {"recovery_demo": True, "simulated_worker_crash": crashed_worker},
        }
    )

    async with sf() as session, session.begin():
        ep = await session.scalar(
            select(Endpoint).where(Endpoint.tenant_id == tenant_id, Endpoint.is_active.is_(True))
        )
        if ep is None:
            ep = Endpoint(
                id=f"ep_{uuid.uuid4().hex[:20]}",
                tenant_id=tenant_id,
                url=f"{str(request.base_url).rstrip('/')}/sandbox/webhook",
                secret="whsec_live_sandbox_demo_key_9988",
                event_types_json='["*"]',
                rate_limit_rps=12.0,
                rate_limit_burst=15,
                is_active=True,
                created_at=now,
            )
            session.add(ep)
            await session.flush()

        session.add(
            Event(
                id=event_id,
                tenant_id=tenant_id,
                event_type="order.crash_recovery_test",
                idempotency_key=f"crash-sim-{uuid.uuid4().hex[:10]}",
                payload_json=envelope,
                created_at=now,
            )
        )
        await session.flush()
        session.add(
            DeliveryTask(
                id=task_id,
                event_id=event_id,
                endpoint_id=ep.id,
                tenant_id=tenant_id,
                event_type="order.crash_recovery_test",
                payload_json=envelope,
                status="in_flight",
                attempt_count=0,
                max_attempts=5,
                next_attempt_at=now - 10.0,
                lease_owner=crashed_worker,
                lease_expires_at=now - 5.0,
                created_at=now,
            )
        )

    bus = _event_bus(request)
    if bus is not None:
        bus.publish(
            "worker.crashed",
            tenant_id=tenant_id,
            event_id=event_id,
            task_id=task_id,
            endpoint_id=ep.id,
            event_type="order.crash_recovery_test",
            detail=f"Simulated SIGKILL on {crashed_worker} with expired lease (-5.0s)",
        )
    return {
        "event_id": event_id,
        "task_id": task_id,
        "endpoint_id": ep.id,
        "crashed_worker": crashed_worker,
        "lease_expired_seconds_ago": 5.0,
    }


@router.post("/v1/chaos/reap-now")
async def trigger_lease_reap_now(request: Request) -> dict[str, int]:
    dispatcher = getattr(request.app.state, "dispatcher", None)
    if dispatcher is None:
        raise HTTPException(status_code=400, detail="Dispatcher unavailable")
    reaped = await dispatcher.reap_expired_leases()
    return {"reaped_count": int(reaped)}


@router.post("/v1/security/verify-signature", response_model=SignatureVerifyResponse)
async def verify_signature_endpoint(body: SignatureVerifyRequest) -> SignatureVerifyResponse:
    parts: dict[str, str] = {}
    for item in body.signature_header.split(","):
        if "=" in item:
            k, v = item.strip().split("=", 1)
            parts[k] = v

    ts_int: int | None = None
    expected_sig: str | None = None
    if "t" in parts:
        try:
            ts_int = int(parts["t"])
            expected_header = sign_payload(body.secret, ts_int, body.payload)
            expected_sig = expected_header.split("v1=", 1)[1]
        except Exception:
            ts_int = None

    try:
        verify_webhook_signature(
            secret=body.secret,
            signature_header=body.signature_header,
            raw_body=body.payload,
            tolerance_seconds=body.tolerance_seconds,
        )
        return SignatureVerifyResponse(
            valid=True,
            timestamp=ts_int,
            expected_signature=expected_sig,
            provided_signature=parts.get("v1"),
            error=None,
        )
    except WebhookSignatureError as exc:
        return SignatureVerifyResponse(
            valid=False,
            timestamp=ts_int,
            expected_signature=expected_sig,
            provided_signature=parts.get("v1"),
            error=str(exc),
        )


def _load_benchmark_sync() -> dict[str, Any]:
    candidates = [
        Path.cwd() / "benchmarks" / "results" / "latest_benchmark.json",
        Path(__file__).resolve().parents[3] / "benchmarks" / "results" / "latest_benchmark.json",
    ]
    for path in candidates:
        if path.exists():
            data: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
            return data
    return {}


@router.get("/v1/benchmarks/summary")
async def get_benchmark_summary() -> dict[str, Any]:
    return await asyncio.to_thread(_load_benchmark_sync)
