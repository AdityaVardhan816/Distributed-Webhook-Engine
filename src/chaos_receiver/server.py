from __future__ import annotations

import asyncio
import json
import os
import random
from typing import Any

from fastapi import FastAPI, Header, HTTPException, Request
from pydantic import BaseModel, Field

from engine.security.signing import WebhookSignatureError, verify_webhook_signature


class ReceiverBehavior(BaseModel):
    mode: str = Field(
        default="healthy",
        description="healthy | force_500 | force_429 | force_400 | flaky",
    )
    flaky_fail_rate: float = Field(default=0.5, ge=0.0, le=1.0)
    artificial_delay_ms: float = Field(default=0.0, ge=0.0)
    verify_secret: str | None = None


def create_chaos_receiver_app(initial_behavior: ReceiverBehavior | None = None) -> FastAPI:
    app = FastAPI(title="Chaos Webhook Receiver", version="0.1.0")
    app.state.behavior = initial_behavior or ReceiverBehavior()
    received_events: list[dict[str, Any]] = []
    received_ids: list[str] = []
    app.state.received_events = received_events
    app.state.received_ids = received_ids
    app.state.signature_failures = 0

    @app.get("/health")
    async def health() -> dict[str, Any]:
        return {
            "status": "ok",
            "mode": app.state.behavior.mode,
            "received_count": len(app.state.received_ids),
            "unique_count": len(set(app.state.received_ids)),
            "signature_failures": app.state.signature_failures,
        }

    @app.post("/admin/behavior")
    async def set_behavior(cfg: ReceiverBehavior) -> dict[str, Any]:
        app.state.behavior = cfg
        return {"status": "updated", "behavior": cfg.model_dump()}

    @app.post("/admin/reset")
    async def reset() -> dict[str, str]:
        app.state.received_events.clear()
        app.state.received_ids.clear()
        app.state.signature_failures = 0
        return {"status": "reset"}

    @app.get("/admin/received")
    async def get_received() -> dict[str, Any]:
        return {
            "total_received": len(app.state.received_ids),
            "unique_event_ids": len(set(app.state.received_ids)),
            "event_ids": app.state.received_ids,
            "signature_failures": app.state.signature_failures,
        }

    @app.post("/webhook")
    async def receive_webhook(
        request: Request,
        x_webhook_id: str = Header(default=""),
        x_webhook_signature: str = Header(default=""),
    ) -> dict[str, str]:
        raw_body = await request.body()
        behavior: ReceiverBehavior = app.state.behavior

        if behavior.artificial_delay_ms > 0:
            await asyncio.sleep(behavior.artificial_delay_ms / 1000.0)

        if behavior.verify_secret:
            try:
                verify_webhook_signature(behavior.verify_secret, x_webhook_signature, raw_body)
            except WebhookSignatureError as exc:
                app.state.signature_failures += 1
                raise HTTPException(status_code=401, detail=str(exc)) from exc

        if behavior.mode == "force_500":
            raise HTTPException(status_code=500, detail="Injected 500 Internal Server Error")
        if behavior.mode == "force_400":
            raise HTTPException(status_code=400, detail="Injected permanent 400 Bad Request")
        if behavior.mode == "force_429":
            raise HTTPException(
                status_code=429,
                detail="Injected 429 Too Many Requests",
                headers={"Retry-After": "0.15"},
            )
        if behavior.mode == "flaky" and random.random() < behavior.flaky_fail_rate:
            raise HTTPException(status_code=503, detail="Injected transient flaky failure")

        payload = json.loads(raw_body.decode("utf-8"))
        app.state.received_ids.append(x_webhook_id or payload.get("event_id", ""))
        app.state.received_events.append(payload)
        return {"status": "accepted"}

    return app


app = create_chaos_receiver_app()

if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "chaos_receiver.server:app",
        host="0.0.0.0",
        port=int(os.getenv("CHAOS_RECEIVER_PORT", "8101")),
        log_level="warning",
    )
