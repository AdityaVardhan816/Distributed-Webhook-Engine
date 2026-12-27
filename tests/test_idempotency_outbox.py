from __future__ import annotations

import asyncio

import httpx
import pytest


@pytest.mark.asyncio
async def test_idempotency_and_outbox_event_type_fanout(
    engine_client: httpx.AsyncClient,
    chaos_receiver_url: str,
) -> None:
    # Register 2 endpoints for same tenant: one subscribes to payment.*, one to refund.*
    ep1 = await engine_client.post(
        "/v1/endpoints",
        json={
            "tenant_id": "merchant_1",
            "url": f"{chaos_receiver_url}/webhook",
            "event_types": ["payment.succeeded"],
            "rate_limit_rps": 100.0,
            "rate_limit_burst": 100,
        },
    )
    ep2 = await engine_client.post(
        "/v1/endpoints",
        json={
            "tenant_id": "merchant_1",
            "url": f"{chaos_receiver_url}/webhook",
            "event_types": ["order.refunded"],
            "rate_limit_rps": 100.0,
            "rate_limit_burst": 100,
        },
    )
    assert ep1.status_code == 201 and ep2.status_code == 201

    # Concurrent duplicate ingest with same Idempotency-Key must produce exact 1 event & 1 task
    payload = {
        "tenant_id": "merchant_1",
        "event_type": "payment.succeeded",
        "payload": {"order_id": "ord_99", "amount": 2500},
    }
    r1, r2, r3 = await asyncio.gather(
        engine_client.post("/v1/events", json=payload, headers={"Idempotency-Key": "idem-ord-99"}),
        engine_client.post("/v1/events", json=payload, headers={"Idempotency-Key": "idem-ord-99"}),
        engine_client.post("/v1/events", json=payload, headers={"Idempotency-Key": "idem-ord-99"}),
    )
    assert all(r.status_code == 202 for r in (r1, r2, r3))
    event_ids = {r.json()["event_id"] for r in (r1, r2, r3)}
    assert len(event_ids) == 1
    assert len(r1.json()["dispatched_task_ids"]) == 1

    # Wait briefly for embedded worker delivery
    await asyncio.sleep(0.35)

    async with httpx.AsyncClient() as c:
        rec = (await c.get(f"{chaos_receiver_url}/admin/received")).json()
    assert rec["total_received"] == 1
    assert rec["unique_event_ids"] == 1
