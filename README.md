# Distributed Webhook & Event Delivery Engine

A reliable, idempotent, per-endpoint rate-limited webhook delivery system built with **FastAPI**, **SQLAlchemy Async (PostgreSQL `SKIP LOCKED` / SQLite WAL)**, **Redis Lua Token Buckets**, **HMAC-SHA256 Signing**, and **Prometheus/Grafana**. Engineered around the **Transactional Outbox** pattern to guarantee zero lost events under database crashes, downstream outages, and worker restarts.

---

## Architecture

```mermaid
flowchart TB
    Producer["Producer Service"] -->|"POST /v1/events + Idempotency-Key"| API["FastAPI Ingestion API"]
    API -->|"Single Atomic DB Transaction"| DB[("PostgreSQL / SQLite Outbox\nEvents + DeliveryTasks")]
    Worker["Concurrent Worker Pool\n(FOR UPDATE SKIP LOCKED / CAS Lease)"] -->|"Claim Due Batch"| DB
    Reaper["Crash-Recovery Lease Reaper"] -->|"Reclaim Expired in_flight Leases"| DB
    Worker --> CB{"Per-Endpoint\nCircuit Breaker"}
    CB -->|"OPEN: Defer w/o Burning Attempts"| DB
    CB -->|"CLOSED / HALF_OPEN"| RL{"Redis Lua Per-Endpoint\nToken Bucket"}
    RL -->|"Throttled: Smooth Defer"| DB
    RL -->|"Allowed"| Sign["HMAC-SHA256 Signer\n(t=<ts>,v1=<hex>)"]
    Sign -->|"HTTP POST"| Target["Customer Webhook / Chaos Receiver"]
    Target -->|"2xx"| Delivered["Mark delivered + Audit Attempt"]
    Target -->|"429 / 5xx / Timeout"| Retry["Full-Jitter Exp. Backoff\n(Honors Retry-After)"]
    Target -->|"4xx Client Bug / Max Retries"| DLQ["Dead-Letter Queue (DLQ)"]
    Operator["Operator Replay API"] -->|"POST /v1/endpoints/{id}/dlq/replay"| DB
```

---

## Key Engineering Features

* **Transactional Outbox + Strict Idempotency (`POST /v1/events`):**
  * Enforces `(tenant_id, idempotency_key)` uniqueness at the database constraint level, returning safe `202 Accepted` replays (`X-Idempotent-Replay: true`) even under concurrent duplicate API calls.
  * Atomically persists the `Event` and fans out matching `DeliveryTask` outbox rows inside a single transaction—eliminating dual-write data loss.
* **Pull-Based Concurrent Worker Pool (`FOR UPDATE SKIP LOCKED`):**
  * On **PostgreSQL**, concurrent worker pools claim non-overlapping due batches using `SELECT ... FOR UPDATE SKIP LOCKED`, allowing horizontal worker scaling without row lock contention.
  * On **SQLite (local dev mode)**, an atomic Compare-And-Swap (`WHERE status IN ('pending','retrying')`) lease claim prevents duplicate processing.
* **Crash Recovery Lease Reaper:** Periodically scans for `in_flight` tasks whose `lease_expires_at` timestamp has passed (simulating a worker `SIGKILL`/OOM crash) and safely returns them to `retrying`.
* **Noisy-Neighbor Isolation (Per-Endpoint Rate Limiting + Circuit Breakers):**
  * Atomic **Redis Lua token buckets** enforce each endpoint's `rate_limit_rps` and `rate_limit_burst`, smoothly deferring excess tasks without burning their retry budget.
  * Per-endpoint circuit breakers isolate dead or tar-pitted customer servers so healthy tenants experience zero delivery starvation.
* **Stripe/Svix-Style Cryptographic Signing & Replay Verification:**
  * Signs every delivery with `X-Webhook-Signature: t=<unix_ts>,v1=<hmac_sha256>` and includes `verify_webhook_signature(...)` enforcing constant-time comparison (`hmac.compare_digest`) and timestamp replay tolerance.
* **Smart Retries, Immutable Audit Log & DLQ Replay:**
  * Retries `5xx`, `429` (honoring `Retry-After`), `408`, and network timeouts using full-jitter exponential backoff; **fails fast** on permanent `4xx` errors (`400`, `401`, `404`, `422`) directly to the **Dead-Letter Queue**.
  * Exposes per-task attempt history (`GET /v1/tasks/{id}/attempts`), DLQ inspection (`GET /v1/dlq`), and single/bulk endpoint replay (`POST /v1/endpoints/{id}/dlq/replay`).
* **Interactive 4-Page Visual Control Plane & Live SSE Stream:**
  * **`/` (Overview):** Zero-G particle canvas hero, interactive Outbox protocol workbench, live "Fire an Event" end-to-end SVG conduit, 5-stage architecture explorer, and Naive vs. Full-Jitter retry simulator.
  * **`/playground` (Chaos Studio):** Switch embedded `/sandbox/webhook` failure modes (`Healthy 200`, `Flaky 503`, `429 Retry-After`, `Force 500`, `Force 400`, `Slow`), launch 15-event Redis Lua throttling bursts, watch live SSE lifecycle events (`/v1/events/stream`), and test constant-time `HMAC-SHA256` signature verification (`/v1/security/verify-signature`).
  * **`/telemetry` (Operations Control Plane):** Filterable outbox task ledger, per-attempt HTTP latency waterfalls, per-endpoint circuit-breaker controls, Dead-Letter Queue 1-click/bulk replay, and a **Simulate Worker SIGKILL -> Lease Reaper** crash-recovery lab.
  * **`/benchmarks` (Chaos & Backoff):** 250-event chaos scorecard (`GET /v1/benchmarks/summary`), interactive Full-Jitter backoff SVG curve, and systems trade-off breakdown.

---

## Verified Tests & Chaos Benchmark

All checks verified on Python 3.12 (`ruff`, `mypy`, 11 integration & UI tests against live ASGI & HTTP Chaos Receivers, plus a 250-event chaos delivery benchmark):

| Check / Benchmark | Measured Result |
| :--- | :--- |
| **Lint & Type Safety** | `ruff`: **0 issues** · `mypy src` (**26 files**): **0 issues** |
| **Test Suite (`pytest`)** | **11 / 11 passed** (concurrent idempotency, HMAC signing & verifier API, 4xx fail-fast, 5xx->DLQ->replay, lease reaper crash recovery, circuit controls, 4-page Web UI & SSE) |
| **Chaos Delivery Benchmark (250 events, 25% 503 failure injection)** | **250 / 250 unique events delivered** (`zero_data_loss: true`), **250 total deliveries** (`0` duplicates), **0 HMAC signature failures**, effective chaos-storm throughput **11.89–12.23 EPS** on single-file SQLite WAL (`p50=789–955 ms` E2E lag under active 503 retries) |

*(Note: Local benchmarks run single-file SQLite WAL, where SQLite's single-writer lock caps concurrent ingest/worker commits; production deployments use PostgreSQL connection pooling with `FOR UPDATE SKIP LOCKED` via `docker-compose.yml`.)*

---

## Quickstart

### 1. Run Locally (Zero External Infra Required)

```bash
python -m venv .venv
# Windows PowerShell: .\.venv\Scripts\Activate.ps1
# Linux/macOS: source .venv/bin/activate

pip install -e ".[dev]"

# Start Webhook Engine API + Embedded Worker Pool + Visual UI + Sandbox Receiver (one command!)
uvicorn engine.main:app --port 8100

# Optional standalone Chaos Receiver (separate process mode)
uvicorn chaos_receiver.server:app --port 8101
```

Open **`http://127.0.0.1:8100/`** for the interactive overview, **`/playground`** for live Chaos Studio & SSE streaming, **`/telemetry`** for the Outbox ledger, HTTP attempt waterfalls, DLQ replay & crash-lease reaper, and **`/benchmarks`** for chaos results and backoff curves.

Register an endpoint & send an idempotent event:

```bash
# 1. Register endpoint
curl -X POST http://127.0.0.1:8100/v1/endpoints \
  -H "Content-Type: application/json" \
  -d '{
    "tenant_id": "acme",
    "url": "http://127.0.0.1:8101/webhook",
    "event_types": ["payment.succeeded"],
    "rate_limit_rps": 50
  }'

# 2. Ingest event idempotently
curl -X POST http://127.0.0.1:8100/v1/events \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: pay-order-1001" \
  -d '{
    "tenant_id": "acme",
    "event_type": "payment.succeeded",
    "payload": {"order_id": "ord_1001", "amount_inr": 49900}
  }'
```

### 2. Run Full Production Stack (Docker Compose)

Starts **PostgreSQL 16**, **Redis**, **Chaos Receiver**, **Webhook Engine**, **Prometheus**, and **Grafana** (at `http://localhost:3001`):

```bash
docker compose up --build
```

### 3. Run Tests & Chaos Benchmark

```bash
ruff check src tests benchmarks
mypy src
pytest -v
python benchmarks/load_and_chaos_test.py
```

---

## Design Trade-Offs

* **PostgreSQL Transactional Outbox vs. Direct Broker Dual-Write:** Writing to the database and publishing straight to Kafka/RabbitMQ risks orphan messages or lost events if one side fails. Putting `delivery_tasks` inside the event transaction guarantees atomicity and enables SQL-native DLQ filtering and bulk replay.
* **Separate `delivery_attempts` Audit Table:** Appending immutable rows per HTTP attempt keeps the hot `delivery_tasks` polling index compact while giving operators full HTTP status/latency forensics.
* **Deferral Without Attempt Penalty for Rate Limits & Open Circuits:** Throttling or circuit-breaking is operational protection, not a permanent failure—tasks re-queue with `next_attempt_at` without consuming retry budget.
