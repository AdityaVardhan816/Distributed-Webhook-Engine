from __future__ import annotations

import socket
import threading
import time
from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import fakeredis.aioredis
import httpx
import pytest
import uvicorn

from chaos_receiver.server import ReceiverBehavior, create_chaos_receiver_app
from engine.config import Settings
from engine.main import create_app


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@pytest.fixture(scope="session")
def chaos_receiver_url() -> Iterator[str]:
    port = _free_port()
    app = create_chaos_receiver_app(ReceiverBehavior(mode="healthy"))
    cfg = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
    srv = uvicorn.Server(config=cfg)
    th = threading.Thread(target=srv.run, daemon=True)
    th.start()

    url = f"http://127.0.0.1:{port}"
    deadline = time.time() + 10.0
    while time.time() < deadline:
        try:
            r = httpx.get(f"{url}/health", timeout=0.5)
            if r.status_code == 200:
                break
        except Exception:
            time.sleep(0.05)

    yield url
    srv.should_exit = True
    th.join(timeout=3.0)


@pytest.fixture(autouse=True)
def reset_receiver(chaos_receiver_url: str) -> Iterator[None]:
    httpx.post(f"{chaos_receiver_url}/admin/reset", timeout=2.0)
    httpx.post(
        f"{chaos_receiver_url}/admin/behavior",
        json=ReceiverBehavior(mode="healthy").model_dump(),
        timeout=2.0,
    )
    yield


@pytest.fixture
async def engine_client(tmp_path: Path) -> AsyncIterator[httpx.AsyncClient]:
    db_path = tmp_path / "test_webhook.db"
    settings = Settings(
        engine_env="local",
        database_url=f"sqlite+aiosqlite:///{db_path.as_posix()}",
        embedded_worker=True,
        worker_concurrency=8,
        worker_poll_interval_sec=0.05,
        worker_batch_size=20,
        task_lease_seconds=2.0,
        reaper_interval_sec=0.3,
        max_delivery_attempts=3,
        base_backoff_seconds=0.08,
        max_backoff_seconds=0.25,
        cb_failure_threshold=10,
        cb_cooldown_seconds=0.5,
        log_level="WARNING",
    )
    fake_redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    app = create_app(settings_override=settings, redis_override=fake_redis)

    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testengine") as ac:
            yield ac
