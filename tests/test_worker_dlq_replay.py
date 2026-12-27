from __future__ import annotations

import asyncio

import httpx
import pytest


@pytest.mark.asyncio
async def test_retries_dlq_and_replay_with_hmac_verification(
    engine_client: httpx.AsyncClient,
    chaos_receiver_url: str,
) -> None:
    secret = "whsec_live_hmac_verification_secret_99"
    ep = await engine_client.post(
        "/v1/endpoints",
        json={
            "tenant_id": "acme",
            "url": f"{chaos_receiver_url}/webhook",
            "secret": secret,
            "event_types": ["*"],
            "rate_limit_rps": 200.0,
            "rate_limit_burst": 200,
        },
    )
    assert ep.status_code == 201
    endpoint_id = ep.json()["id"]

    # Force Chaos Receiver into 500 mode while enforcing HMAC signature verification
    async with httpx.AsyncClient() as c:
        await c.post(
            f"{chaos_receiver_url}/admin/behavior",
            json={"mode": "force_500", "verify_secret": secret},
        )

    ing = await engine_client.post(
        "/v1/events",
        json={"tenant_id": "acme", "event_type": "invoice.paid", "payload": {"inv": "INV-1"}},
    )
    assert ing.status_code == 202
    task_id = ing.json()["dispatched_task_ids"][0]
    event_id = ing.json()["event_id"]

    # Poll until exhausted (max_attempts=3) -> transitions to dead_letter
    deadline = asyncio.get_running_loop().time() + 5.0
    task_status = ""
    while asyncio.get_running_loop().time() < deadline:
        tasks = (await engine_client.get(f"/v1/events/{event_id}/tasks")).json()
        task_status = tasks[0]["status"]
        if task_status == "dead_letter":
            break
        await asyncio.sleep(0.08)

    assert task_status == "dead_letter"
    attempts = (await engine_client.get(f"/v1/tasks/{task_id}/attempts")).json()
    assert len(attempts) == 3
    assert all(a["http_status"] == 500 and a["success"] is False for a in attempts)

    dlq_items = (await engine_client.get("/v1/dlq", params={"endpoint_id": endpoint_id})).json()
    assert len(dlq_items) == 1

    # Recover receiver to healthy mode and replay endpoint DLQ
    async with httpx.AsyncClient() as c:
        await c.post(
            f"{chaos_receiver_url}/admin/behavior",
            json={"mode": "healthy", "verify_secret": secret},
        )

    replay = await engine_client.post(f"/v1/endpoints/{endpoint_id}/dlq/replay")
    assert replay.status_code == 200
    assert replay.json()["replayed_count"] == 1

    # Wait for replayed delivery
    deadline = asyncio.get_running_loop().time() + 4.0
    while asyncio.get_running_loop().time() < deadline:
        tasks = (await engine_client.get(f"/v1/events/{event_id}/tasks")).json()
        if tasks[0]["status"] == "delivered":
            task_status = "delivered"
            break
        await asyncio.sleep(0.05)

    assert task_status == "delivered"
    async with httpx.AsyncClient() as c:
        rec = (await c.get(f"{chaos_receiver_url}/admin/received")).json()
    assert rec["total_received"] == 1
    assert rec["signature_failures"] == 0


@pytest.mark.asyncio
async def test_4xx_non_retryable_fails_fast_to_dlq(
    engine_client: httpx.AsyncClient,
    chaos_receiver_url: str,
) -> None:
    await engine_client.post(
        "/v1/endpoints",
        json={
            "tenant_id": "acme400",
            "url": f"{chaos_receiver_url}/webhook",
            "event_types": ["*"],
        },
    )
    async with httpx.AsyncClient() as c:
        await c.post(f"{chaos_receiver_url}/admin/behavior", json={"mode": "force_400"})

    ing = await engine_client.post(
        "/v1/events",
        json={"tenant_id": "acme400", "event_type": "user.created", "payload": {"id": 1}},
    )
    task_id = ing.json()["dispatched_task_ids"][0]
    event_id = ing.json()["event_id"]

    deadline = asyncio.get_running_loop().time() + 3.0
    status = ""
    while asyncio.get_running_loop().time() < deadline:
        tasks = (await engine_client.get(f"/v1/events/{event_id}/tasks")).json()
        status = tasks[0]["status"]
        if status == "dead_letter":
            break
        await asyncio.sleep(0.05)

    assert status == "dead_letter"
    attempts = (await engine_client.get(f"/v1/tasks/{task_id}/attempts")).json()
    # Must fail fast on attempt #1 without wasting retry budget
    assert len(attempts) == 1
    assert attempts[0]["http_status"] == 400
