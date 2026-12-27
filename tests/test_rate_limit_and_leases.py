from __future__ import annotations

import asyncio
import time
from pathlib import Path

import fakeredis.aioredis
import httpx
import pytest
from sqlalchemy import insert

from engine.config import Settings
from engine.db.models import DeliveryTask, Endpoint, Event
from engine.db.session import create_engine_and_sessionmaker, init_db
from engine.rate_limit.bucket import EndpointRateLimiter
from engine.worker.dispatcher import WebhookDispatcher


@pytest.mark.asyncio
async def test_lease_reaper_recovers_crashed_in_flight_task(
    tmp_path: Path,
    chaos_receiver_url: str,
) -> None:
    db_path = tmp_path / "reaper.db"
    settings = Settings(
        database_url=f"sqlite+aiosqlite:///{db_path.as_posix()}",
        task_lease_seconds=2.0,
        worker_poll_interval_sec=0.05,
        embedded_worker=False,
    )
    db_engine, sf = create_engine_and_sessionmaker(settings.database_url)
    await init_db(db_engine)

    fake_redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    limiter = EndpointRateLimiter(fake_redis)

    async with sf() as session, session.begin():
        await session.execute(
            insert(Endpoint).values(
                id="ep_crash",
                tenant_id="t_crash",
                url=f"{chaos_receiver_url}/webhook",
                secret="whsec_crash_test_1234567890",
                event_types_json='["*"]',
                rate_limit_rps=100.0,
                rate_limit_burst=100,
                is_active=True,
                created_at=time.time(),
            )
        )
        await session.execute(
            insert(Event).values(
                id="evt_crash",
                tenant_id="t_crash",
                event_type="order.paid",
                payload_json='{"event_id":"evt_crash","data":{"ok":true}}',
                created_at=time.time(),
            )
        )
        # Simulate task left stuck in_flight by a dead worker whose lease expired 5s ago
        await session.execute(
            insert(DeliveryTask).values(
                id="tsk_crash",
                event_id="evt_crash",
                endpoint_id="ep_crash",
                tenant_id="t_crash",
                event_type="order.paid",
                payload_json='{"event_id":"evt_crash","data":{"ok":true}}',
                status="in_flight",
                attempt_count=0,
                max_attempts=3,
                next_attempt_at=time.time() - 10,
                lease_owner="dead-worker-99",
                lease_expires_at=time.time() - 5.0,
                created_at=time.time() - 10,
            )
        )

    async with httpx.AsyncClient() as http_client:
        dispatcher = WebhookDispatcher(
            session_factory=sf,
            http_client=http_client,
            rate_limiter=limiter,
            settings=settings,
        )
        reaped = await dispatcher.reap_expired_leases()
        assert reaped == 1

        # Start dispatcher briefly to deliver the recovered task
        await dispatcher.start()
        await asyncio.sleep(0.35)
        await dispatcher.stop()

    async with sf() as session:
        task = await session.get(DeliveryTask, "tsk_crash")
        assert task is not None
        assert task.status == "delivered"

    async with httpx.AsyncClient() as c:
        rec = (await c.get(f"{chaos_receiver_url}/admin/received")).json()
    assert rec["total_received"] == 1

    await fake_redis.aclose()
    await db_engine.dispose()
