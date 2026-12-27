from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import fakeredis.aioredis
import httpx
import redis.asyncio as aioredis
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles

from engine.api.routes import router
from engine.api.sandbox import sandbox_router
from engine.config import Settings, get_settings
from engine.db.session import create_engine_and_sessionmaker, init_db
from engine.logging_setup import configure_logging
from engine.rate_limit.bucket import EndpointRateLimiter
from engine.telemetry.event_bus import DeliveryEventBus
from engine.ui.routes_ui import STATIC_DIR, ui_router
from engine.worker.dispatcher import WebhookDispatcher


def _create_redis(settings: Settings) -> Any:
    if settings.engine_env == "production" or settings.use_external_redis:
        return aioredis.from_url(settings.redis_url, decode_responses=True)
    return fakeredis.aioredis.FakeRedis(decode_responses=True)


def create_app(
    settings_override: Settings | None = None,
    redis_override: Any | None = None,
    http_client_override: httpx.AsyncClient | None = None,
) -> FastAPI:
    """Create configured FastAPI application for Webhook Engine + optional embedded worker."""
    settings = settings_override or get_settings()
    configure_logging(settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        db_engine, session_factory = create_engine_and_sessionmaker(settings.database_url)
        await init_db(db_engine)

        owns_http = http_client_override is None
        http_client = http_client_override or httpx.AsyncClient(
            limits=httpx.Limits(max_connections=200, max_keepalive_connections=50)
        )
        redis_client = redis_override if redis_override is not None else _create_redis(settings)
        event_bus = DeliveryEventBus()
        limiter = EndpointRateLimiter(redis_client=redis_client)
        dispatcher = WebhookDispatcher(
            session_factory=session_factory,
            http_client=http_client,
            rate_limiter=limiter,
            settings=settings,
            event_bus=event_bus,
        )

        app.state.settings = settings
        app.state.db_engine = db_engine
        app.state.session_factory = session_factory
        app.state.redis_client = redis_client
        app.state.event_bus = event_bus
        app.state.dispatcher = dispatcher

        if settings.embedded_worker:
            await dispatcher.start()

        try:
            yield
        finally:
            if settings.embedded_worker:
                await dispatcher.stop()
            if owns_http:
                await http_client.aclose()
            if redis_override is None and hasattr(redis_client, "aclose"):
                await redis_client.aclose()
            await db_engine.dispose()

    app = FastAPI(
        title="Distributed Webhook & Event Delivery Engine",
        description="Transactional outbox, SKIP LOCKED worker pool, HMAC signing, rate limiting & DLQ replay.",
        version="0.2.0",
        lifespan=lifespan,
    )
    app.include_router(router)
    app.include_router(sandbox_router)
    app.include_router(ui_router)
    if Path(STATIC_DIR).exists():
        app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")
    return app


app = create_app()
