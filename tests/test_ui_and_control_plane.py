from __future__ import annotations

import time

import httpx
import pytest

from engine.security.signing import sign_payload


@pytest.mark.asyncio
async def test_ui_pages_and_static_assets_serve_cleanly(
    engine_client: httpx.AsyncClient,
) -> None:
    for path in ("/", "/playground", "/telemetry", "/dashboard", "/benchmarks"):
        res = await engine_client.get(path)
        assert res.status_code == 200
        assert "text/html" in res.headers["content-type"]

    for asset in ("/static/styles.css", "/static/nav.js"):
        res = await engine_client.get(asset)
        assert res.status_code == 200


@pytest.mark.asyncio
async def test_control_plane_stats_tasks_crash_reaper_and_hmac_verifier(
    engine_client: httpx.AsyncClient,
    chaos_receiver_url: str,
) -> None:
    ep = await engine_client.post(
        "/v1/endpoints",
        json={
            "tenant_id": "ops_tenant",
            "url": f"{chaos_receiver_url}/webhook",
            "secret": "whsec_control_plane_test_secret_123",
            "event_types": ["*"],
            "rate_limit_rps": 50.0,
            "rate_limit_burst": 50,
        },
    )
    assert ep.status_code == 201
    ep_id = ep.json()["id"]

    # Simulate crashed worker lease and verify manual reap rescues it
    sim = await engine_client.post("/v1/chaos/simulate-crash-lease?tenant_id=ops_tenant")
    assert sim.status_code == 200
    sim_task_id = sim.json()["task_id"]

    reap = await engine_client.post("/v1/chaos/reap-now")
    assert reap.status_code == 200
    assert reap.json()["reaped_count"] >= 1

    # Verify circuit breaker open & reset endpoints
    opened = await engine_client.post(f"/v1/endpoints/{ep_id}/circuit/open")
    assert opened.status_code == 200
    assert opened.json()["circuit"]["state"] == "open"

    reset = await engine_client.post(f"/v1/endpoints/{ep_id}/circuit/reset")
    assert reset.status_code == 200
    assert reset.json()["circuit"]["state"] == "closed"

    # Stats & filtered tasks ledger
    stats = (await engine_client.get("/v1/stats")).json()
    assert stats["tasks_total"] >= 1
    assert "status_counts" in stats

    tasks = (await engine_client.get("/v1/tasks", params={"tenant_id": "ops_tenant"})).json()
    assert any(t["id"] == sim_task_id for t in tasks)

    recent = (await engine_client.get("/v1/events/recent")).json()
    assert any(item["kind"] == "lease.reaped" for item in recent)

    # Signature verifier endpoint: valid + tampered failure
    payload = '{"event_id":"evt_1","ok":true}'
    secret = "whsec_verify_demo_secret_123456"
    hdr = sign_payload(secret, int(time.time()), payload)
    ok_res = (
        await engine_client.post(
            "/v1/security/verify-signature",
            json={"secret": secret, "signature_header": hdr, "payload": payload},
        )
    ).json()
    assert ok_res["valid"] is True

    bad_res = (
        await engine_client.post(
            "/v1/security/verify-signature",
            json={"secret": secret, "signature_header": hdr, "payload": '{"event_id":"evt_1","ok":false}'},
        )
    ).json()
    assert bad_res["valid"] is False
