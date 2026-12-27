from __future__ import annotations

import asyncio
import json
import socket
import statistics
import tempfile
import threading
import time
from pathlib import Path

import fakeredis.aioredis
import httpx
import uvicorn

from chaos_receiver.server import ReceiverBehavior, create_chaos_receiver_app
from engine.config import Settings
from engine.main import create_app


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _percentile(vals: list[float], pct: float) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    idx = min(len(s) - 1, int(round((pct / 100.0) * (len(s) - 1))))
    return s[idx]


def _start_uvicorn(app: object, port: int) -> tuple[uvicorn.Server, threading.Thread]:
    cfg = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
    srv = uvicorn.Server(cfg)
    th = threading.Thread(target=srv.run, daemon=True)
    th.start()
    url = f"http://127.0.0.1:{port}"
    deadline = time.time() + 10.0
    while time.time() < deadline:
        for path in ("/health/live", "/health"):
            try:
                if httpx.get(f"{url}{path}", timeout=0.5).status_code == 200:
                    return srv, th
            except Exception:
                pass
        time.sleep(0.05)
    return srv, th


async def run_load_and_chaos(total_events: int = 250, flaky_rate: float = 0.25) -> dict[str, object]:
    recv_port = _free_port()
    eng_port = _free_port()
    secret = "whsec_benchmark_hmac_secret_123456"

    recv_app = create_chaos_receiver_app(
        ReceiverBehavior(
            mode="flaky",
            flaky_fail_rate=flaky_rate,
            artificial_delay_ms=2.0,
            verify_secret=secret,
        )
    )
    recv_srv, recv_th = _start_uvicorn(recv_app, recv_port)
    recv_url = f"http://127.0.0.1:{recv_port}"

    with tempfile.TemporaryDirectory() as tmpdir:
        db_file = Path(tmpdir) / "bench_webhook.db"
        settings = Settings(
            engine_env="local",
            database_url=f"sqlite+aiosqlite:///{db_file.as_posix()}",
            embedded_worker=True,
            worker_concurrency=32,
            worker_poll_interval_sec=0.03,
            worker_batch_size=50,
            max_delivery_attempts=6,
            base_backoff_seconds=0.05,
            max_backoff_seconds=0.4,
            cb_failure_threshold=500,  # allow flaky chaos storm retries without tripping CB
            log_level="ERROR",
        )
        eng_app = create_app(
            settings_override=settings,
            redis_override=fakeredis.aioredis.FakeRedis(decode_responses=True),
        )
        eng_srv, eng_th = _start_uvicorn(eng_app, eng_port)
        eng_url = f"http://127.0.0.1:{eng_port}"

        async with httpx.AsyncClient(base_url=eng_url, timeout=15.0) as client:
            ep_resp = await client.post(
                "/v1/endpoints",
                json={
                    "tenant_id": "bench_merchant",
                    "url": f"{recv_url}/webhook",
                    "secret": secret,
                    "event_types": ["*"],
                    "rate_limit_rps": 2000.0,
                    "rate_limit_burst": 2000,
                },
            )
            assert ep_resp.status_code == 201

            ingest_latencies: list[float] = []
            sem = asyncio.Semaphore(40)
            event_ids: list[str] = []

            async def ingest(i: int) -> None:
                async with sem:
                    t0 = time.perf_counter()
                    r = await client.post(
                        "/v1/events",
                        json={
                            "tenant_id": "bench_merchant",
                            "event_type": "payment.succeeded",
                            "payload": {"seq": i, "amount": 1000 + i},
                        },
                        headers={"Idempotency-Key": f"bench-evt-{i}"},
                    )
                    ingest_latencies.append((time.perf_counter() - t0) * 1000.0)
                    assert r.status_code == 202
                    event_ids.append(r.json()["event_id"])

            t_ingest_start = time.perf_counter()
            await asyncio.gather(*(ingest(i) for i in range(total_events)))
            ingest_wall = time.perf_counter() - t_ingest_start

            # Poll receiver until all unique events are delivered despite 25% 503 chaos storm
            deadline = time.perf_counter() + 25.0
            async with httpx.AsyncClient(base_url=recv_url, timeout=5.0) as rc:
                received_unique = 0
                while time.perf_counter() < deadline:
                    stat = (await rc.get("/admin/received")).json()
                    received_unique = stat["unique_event_ids"]
                    if received_unique >= total_events:
                        break
                    await asyncio.sleep(0.08)
                final_recv = (await rc.get("/admin/received")).json()

            delivery_wall = time.perf_counter() - t_ingest_start

            # Collect end-to-end delivery lag & attempt stats from DB via sample or task endpoint
            lags_ms: list[float] = []
            for eid in event_ids[: min(60, len(event_ids))]:
                tasks = (await client.get(f"/v1/events/{eid}/tasks")).json()
                for t in tasks:
                    if t["delivered_at"] is not None:
                        lags_ms.append((t["delivered_at"] - t["created_at"]) * 1000.0)

        eng_srv.should_exit = True
        eng_th.join(timeout=3.0)

    recv_srv.should_exit = True
    recv_th.join(timeout=3.0)

    return {
        "total_events": total_events,
        "chaos_flaky_fail_rate": flaky_rate,
        "ingest_wall_sec": round(ingest_wall, 3),
        "ingest_throughput_eps": round(total_events / ingest_wall, 2),
        "ingest_latency_ms": {
            "p50": round(_percentile(ingest_latencies, 50), 2),
            "p95": round(_percentile(ingest_latencies, 95), 2),
            "p99": round(_percentile(ingest_latencies, 99), 2),
        },
        "total_delivery_wall_sec": round(delivery_wall, 3),
        "effective_delivery_eps": round(final_recv["unique_event_ids"] / delivery_wall, 2),
        "unique_events_delivered": final_recv["unique_event_ids"],
        "total_http_deliveries_received": final_recv["total_received"],
        "hmac_signature_failures": final_recv["signature_failures"],
        "zero_data_loss": final_recv["unique_event_ids"] == total_events,
        "e2e_delivery_lag_sample_ms": {
            "p50": round(_percentile(lags_ms, 50), 2) if lags_ms else 0.0,
            "p95": round(_percentile(lags_ms, 95), 2) if lags_ms else 0.0,
            "mean": round(statistics.mean(lags_ms), 2) if lags_ms else 0.0,
        },
    }


if __name__ == "__main__":
    report = asyncio.run(run_load_and_chaos())
    out_dir = Path(__file__).parent / "results"
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "latest_benchmark.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))
