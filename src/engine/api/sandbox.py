from __future__ import annotations

import asyncio
import json
import random
import time
from collections import deque
from typing import Any

from fastapi import APIRouter, Header, HTTPException, Request
from pydantic import BaseModel, Field

from engine.security.signing import WebhookSignatureError, verify_webhook_signature

sandbox_router = APIRouter(prefix="/sandbox", tags=["Sandbox Chaos Receiver"])


class SandboxBehavior(BaseModel):
    mode: str = Field(
        default="healthy",
        description="healthy | force_500 | force_429 | force_400 | flaky | slow",
    )
    flaky_fail_rate: float = Field(default=0.45, ge=0.0, le=1.0)
    artificial_delay_ms: float = Field(default=12.0, ge=0.0, le=5000.0)
    verify_secret: str | None = Field(default="whsec_live_sandbox_demo_key_9988")


def _ensure_state(request: Request) -> None:
    if not hasattr(request.app.state, "sandbox_behavior"):
        request.app.state.sandbox_behavior = SandboxBehavior()
    if not hasattr(request.app.state, "sandbox_received"):
        request.app.state.sandbox_received = deque(maxlen=250)
    if not hasattr(request.app.state, "sandbox_stats"):
        request.app.state.sandbox_stats = {
            "total_attempts_seen": 0,
            "accepted": 0,
            "injected_failures": 0,
            "signature_failures": 0,
        }


@sandbox_router.get("/behavior")
async def get_sandbox_behavior(request: Request) -> dict[str, Any]:
    _ensure_state(request)
    behavior: SandboxBehavior = request.app.state.sandbox_behavior
    return {
        "behavior": behavior.model_dump(),
        "stats": request.app.state.sandbox_stats,
    }


@sandbox_router.post("/behavior")
async def set_sandbox_behavior(request: Request, cfg: SandboxBehavior) -> dict[str, Any]:
    _ensure_state(request)
    request.app.state.sandbox_behavior = cfg
    return {"status": "updated", "behavior": cfg.model_dump()}


@sandbox_router.get("/received")
async def get_sandbox_received(request: Request) -> dict[str, Any]:
    _ensure_state(request)
    items = list(request.app.state.sandbox_received)
    items.reverse()
    unique_ids = {item["event_id"] for item in items if item.get("event_id")}
    return {
        "stats": request.app.state.sandbox_stats,
        "unique_accepted": len(unique_ids),
        "deliveries": items[:40],
    }


@sandbox_router.post("/reset")
async def reset_sandbox(request: Request) -> dict[str, str]:
    _ensure_state(request)
    request.app.state.sandbox_received.clear()
    request.app.state.sandbox_stats = {
        "total_attempts_seen": 0,
        "accepted": 0,
        "injected_failures": 0,
        "signature_failures": 0,
    }
    return {"status": "reset"}


@sandbox_router.post("/webhook")
async def sandbox_webhook_target(
    request: Request,
    x_webhook_id: str = Header(default=""),
    x_webhook_task_id: str = Header(default=""),
    x_webhook_event_type: str = Header(default=""),
    x_webhook_timestamp: str = Header(default=""),
    x_webhook_signature: str = Header(default=""),
) -> dict[str, Any]:
    _ensure_state(request)
    raw_body = await request.body()
    behavior: SandboxBehavior = request.app.state.sandbox_behavior
    stats: dict[str, int] = request.app.state.sandbox_stats
    stats["total_attempts_seen"] += 1

    delay_ms = behavior.artificial_delay_ms
    if behavior.mode == "slow":
        delay_ms = max(delay_ms, 650.0)
    if delay_ms > 0:
        await asyncio.sleep(delay_ms / 1000.0)

    hmac_verified = False
    if behavior.verify_secret and x_webhook_signature:
        try:
            verify_webhook_signature(behavior.verify_secret, x_webhook_signature, raw_body)
            hmac_verified = True
        except WebhookSignatureError as exc:
            stats["signature_failures"] += 1
            raise HTTPException(status_code=401, detail=str(exc)) from exc

    if behavior.mode == "force_500":
        stats["injected_failures"] += 1
        raise HTTPException(status_code=500, detail="Chaos Sandbox injected 500 Internal Server Error")
    if behavior.mode == "force_400":
        stats["injected_failures"] += 1
        raise HTTPException(status_code=400, detail="Chaos Sandbox injected permanent 400 Bad Request")
    if behavior.mode == "force_429":
        stats["injected_failures"] += 1
        raise HTTPException(
            status_code=429,
            detail="Chaos Sandbox injected 429 Too Many Requests",
            headers={"Retry-After": "0.6"},
        )
    if behavior.mode == "flaky" and random.random() < behavior.flaky_fail_rate:
        stats["injected_failures"] += 1
        raise HTTPException(status_code=503, detail="Chaos Sandbox injected transient 503 failure")

    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except Exception:
        payload = {"raw": raw_body.decode("utf-8", errors="replace")}

    stats["accepted"] += 1
    evt_id = x_webhook_id or str(payload.get("event_id", ""))
    request.app.state.sandbox_received.append(
        {
            "received_at": time.time(),
            "event_id": evt_id,
            "task_id": x_webhook_task_id,
            "event_type": x_webhook_event_type or payload.get("event_type"),
            "timestamp": x_webhook_timestamp,
            "signature": x_webhook_signature,
            "hmac_verified": hmac_verified,
            "payload": payload.get("data", payload),
        }
    )
    return {"status": "accepted", "event_id": evt_id, "hmac_verified": hmac_verified}
