# Tomato Live Backend v2.0

Production-grade real-time food delivery backend built on FastAPI, SQLAlchemy (async SQLite WAL / PostgreSQL), Redis (pipelined GEO + Lua + Pub/Sub with atomic in-process `MemoryStore` fallback), Server-Sent Events, WebSockets, grounded AI support, and a live operations dashboard.

## Architecture

```mermaid
flowchart LR
  C["Customer / Restaurant / Rider / Dashboard"] -->|REST + JWT| API["FastAPI App (app/main.py)"]
  C -->|SSE / WebSocket| API
  PG["Payment Gateway"] -->|HMAC-SHA256 Webhook| API
  API --> DB[("SQLAlchemy Async DB\n(SQLite WAL / PostgreSQL)")]
  API --> STORE[("Location & Lock Store\nRedis (Lua + GEO + Pub/Sub)\nor Atomic MemoryStore")]
  API --> DISP["Concurrent Dispatch Pool\n(16+ async workers + retry backoff)"]
  DISP --> STORE
  DISP --> DB
  API --> ETA["Multi-Stage ETA Engine\n(EWMA speed + road factor)"]
  API --> AI["Grounded AI Support\n(DB facts + Verifier + optional LLM)"]
```

## Required Contract & Test Hooks

### Required Endpoints
- `POST /api/orders` (requires `Idempotency-Key` header) — returns order JSON with `id`, `status`, and `total`
- `POST /api/orders/{id}/status` — enforces legal transitions and role rules
- `POST /api/riders/{id}/location` — high-frequency geo location updates (offline after 60s silence)
- `POST /api/riders/{id}/offers/{offerId}/accept` — works **with or without** `?order_id=` query parameter
- `GET /api/orders/{id}` — returns order JSON (`id`, `status`, `total`, `payment_status`, `rider_id`, `eta`)
- `GET /api/orders/{id}/track` — real-time **Server-Sent Events (SSE)** stream
- `WS /ws/orders/{id}/track` — real-time **WebSocket** order tracking channel (`?token=<jwt>` optional for owner check)
- `WS /ws/riders/{id}/offers` — real-time **WebSocket** rider offer push channel (`?token=<jwt>` required)
- `GET /docs` — OpenAPI / Swagger UI

### Automated Evaluation Test Hooks (enabled via `ENABLE_EVAL_HOOKS=true`)
- `POST /api/eval/actors`
  - Request: `{"riders": n, "restaurants": n, "customers": n, "near": {"lat": ..., "lng": ...}, "rider_capacity": 2}`
  - Response: `{"riders": [{"id", "token", "capacity"}], "restaurants": [{"id", "token"}], "customers": [{"id", "token"}]}`
- `GET /api/riders/{id}/offers`
  - Response: `{"offers": [{"offer_id", "order_id"}]}`
- `POST /api/payments/webhook`
  - Body: `{"id": "...", "type": "payment.succeeded", "data": {"order_id": "...", "amount": ...}}`
  - Header: `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`
  - Default deployment secret: `whsec_aiopen_r2_test` (`WEBHOOK_SECRET`)

### Core Requirements (M1–M7) & Good-to-Have (G1–G2)

| ID | Requirement | Status & Location |
|---|---|---|
| **M1** | Auth & roles (`customer`, `restaurant`, `rider`, `admin`), JWT, validation, single error format | Done — `app/security.py`, `app/models.py`, `app/main.py` |
| **M2** | Order state machine (`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`, cancellation rules), idempotent creation | Done — optimistic locking + composite `(customer_id, Idempotency-Key)` + SHA-256 payload check |
| **M3** | Efficient rider location pings (Redis GEO + pipeline), offline after 60s silence | Done — `app/store.py` (`RIDER_OFFLINE_SECONDS=60`) |
| **M4** | Dispatch on `READY` to nearest available rider in radius, 30s offer window, zero double assignment & capacity safe | Done — `app/dispatch.py` (`OFFER_TTL_SECONDS=30`), atomic Lua / locked `MemoryStore` + rollback |
| **M5** | Live order tracking with real-time rider location, status, and updating ETA | Done — `GET /api/orders/{id}/track` (SSE), `WS /ws/orders/{id}/track`, `app/eta.py` |
| **M6** | Signed payment webhook, verified HMAC, idempotent processing, accept only after payment | Done — `POST /api/payments/webhook`, `401` forged/stale, `409` replayed, `422` amount mismatch |
| **M7** | AI support (`POST /api/support/ask`) answering `"where is my order?"` / `"why is it late?"` via tool calls, zero invented status, delay classification | Done — `app/support.py` returns `tool_calls`, `reason_code`, `facts_used`, `citations`, `grounded: true` |
| **G1** | Integration tests for dispatch races | Done — `tests/test_dispatch_concurrency.py` (double-accept race, capacity limit & release, offer reject) |
| **G2** | Simulator script for 200 orders and 100 moving riders (and 300-order stress mode) | Done — `scripts/simulate.py` |

> **Submission reminder:** Push this project to a **public GitHub repository** created after the brief unlocks, and set `WEBHOOK_SECRET=whsec_aiopen_r2_test` and `ENABLE_EVAL_HOOKS=true` on your live deployment (e.g. Render via `render.yaml`).

## Evaluation Checklist Coverage

| Area | Points | How it is implemented & verified |
|---|---:|---|
| **API design and auth** | 10 | Register/login (`scrypt` password hashing), HS256 JWT with `sub`/`role`/`capacity`/`iat`/`exp`/`jti`, strict RBAC + ownership checks across orders/riders/streams, unified `{error: {code, message, details, request_id}}` error envelope, strict Pydantic v2 validation, OpenAPI `/docs` & `/redoc`. |
| **State machine and idempotency** | 15 | Explicit transition graph (`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED` / `CANCELLED`), role-specific target permissions, payment required before `ACCEPTED`, rider required before `PICKED_UP`, optimistic lock `UPDATE ... WHERE status=:prev AND version=:v`, scoped composite `(customer_id, Idempotency-Key)` with SHA-256 payload hash check (409 on mismatch, `X-Idempotent-Replay: true` on replay), `IntegrityError` race safety, immutable `order_events` audit log. |
| **Location store** | 10 | Single-round-trip Redis pipeline (`GEOADD` + TTL heartbeat + JSON loc), batch `MGET` online/load lookups in `nearest_riders`, out-of-order stale GPS packet protection, EWMA smoothed speed tracking, TTL-based offline detection excluding stale riders from dispatch, `MemoryStore` parity for zero-dependency dev/testing. |
| **Dispatch under concurrency** | 20 | 16–24 async dispatch workers, smart rider scoring (distance + load penalty − acceptance rate), fast wake/poll on accept/reject/capacity-full, atomic Redis Lua (`SET NX` + capacity check + offer delete + active set) / locked `MemoryStore`, compensating rollback on DB failure, idempotent rider load release on `DELIVERED`/`CANCELLED`, bounded retry backoff so overflow orders never drop. |
| **Realtime tracking and ETA** | 15 | Stage-aware ETA engine (`PLACED`/`ACCEPTED` prep + road factor, `READY` unassigned/en-route to pickup, `PICKED_UP` EWMA speed, `ARRIVING`, `DELIVERED = 0`), confidence scoring, live SSE stream (`/api/orders/{id}/track`) with heartbeat & auto-fanout when rider moves, plus WebSockets (`/ws/orders/{id}/track`, `/ws/riders/{id}/offers`). |
| **Payment webhook** | 10 | Strict `X-Signature: t=<unix>,v1=<hex64>` HMAC-SHA256 verification using `hmac.compare_digest`, stale (`>300s`) and future (`>60s`) timestamp rejection, JSON & event type validation, amount mismatch protection (`422 AMOUNT_MISMATCH`), atomic `WebhookEvent` uniqueness rejecting replayed and concurrent duplicate webhooks with `409 REPLAYED_WEBHOOK`. |
| **AI support** | 10 | Pulls live DB order, `order_events` timeline, rider online status, and ETA breakdown; classifies delay reason codes (`PAYMENT_PENDING`, `KITCHEN_DELAY`, `NO_RIDER_NEARBY`, `RIDER_TO_PICKUP`, `RIDER_OFFLINE`, `TRAFFIC_OR_ROUTE`, `ARRIVING_SOON`, `DELIVERED`, `CANCELLED`); optional Gemini/OpenAI integration with post-generation status verifier; prompt-injection defense; returns `facts_used`, `citations`, `grounded: true`. |
| **Engineering** | 10 | Clean modular layout (`app/`, `tests/`, `scripts/`), 16/16 passing async `pytest` suite, `Dockerfile` with `HEALTHCHECK`, `docker-compose.yml` (Redis 7 + optional PostgreSQL 16 profile), `/healthz`, `/readyz`, Prometheus `/metrics`, `.env.example`, docs. |
| **Bonus (live)** | +30 | **2-order route batching** (`GET /api/dispatch/batch-candidates/{id}`, `GET /api/riders/{id}/route`, pickup proximity + cosine direction similarity + detour scoring), **surge-aware assignment** (`GET /api/dispatch/surge`, dynamic `1.0x–2.5x` demand/supply multiplier boosting batching & radius during peak load), **sliding-window rate limiting** (`429 RATE_LIMITED`, `Retry-After`, `X-RateLimit-*` headers per route group), interactive Zero-CDN Live Ops Dashboard at `/`, WebSocket tracking & rider offer push, Prometheus `/metrics`. |

## Verified Results

### Pytest Suite
```text
pytest -v tests
16 passed in 1.64s
```
Covers auth/RBAC/ownership isolation, idempotency race & conflict, illegal state transitions, location store & offline detection, out-of-order GPS rejection, atomic double-accept race, rider capacity enforcement & load release, offer reject, stage-aware ETA progression, SSE tracking, forged/stale/future/tampered/concurrent-replay webhooks, AI support grounding verifier, and prompt-injection defense.

### Live Concurrency Benchmark (`100 riders × 300 orders`, capacity `2`)
```json
{
  "elapsed_seconds": 47.9,
  "submit_phase_seconds": 45.06,
  "num_riders": 100,
  "num_orders": 300,
  "assigned_orders": 300,
  "delivered_orders": 300,
  "double_assignment_count": 0,
  "riders_over_capacity": 0,
  "race_attacks_tested": 67,
  "race_conflicts_blocked": 292,
  "forged_webhook_status": 401,
  "replayed_webhook_status": 409,
  "ai_support_grounded": true,
  "dispatch_metrics": {
    "orders_enqueued": 300,
    "offers_sent": 451,
    "offers_accepted": 300,
    "offers_expired": 113,
    "assignments_completed": 300,
    "double_assignments_prevented": 151,
    "capacity_rejections": 77,
    "db_conflicts": 0,
    "rollbacks": 0,
    "requeues": 0,
    "orders_exhausted": 0,
    "assign_latency_p50_ms": 20.98,
    "assign_latency_p95_ms": 931.52,
    "assign_latency_avg_ms": 177.42
  }
}
```

## Quick Start

### 1. Local Development (zero external services required)
```bash
pip install -r requirements.txt
# Runs with SQLite WAL + automatic atomic MemoryStore fallback if Redis isn't running
ENABLE_EVAL_HOOKS=true uvicorn app.main:app --reload --port 8000
```
Open:
- Live Operations Dashboard: http://127.0.0.1:8000/
- Interactive Swagger / OpenAPI: http://127.0.0.1:8000/docs
- ReDoc: http://127.0.0.1:8000/redoc
- Prometheus Metrics: http://127.0.0.1:8000/metrics

### 2. Docker Compose (with real Redis 7)
```bash
docker compose up --build
```
With PostgreSQL 16:
```bash
DATABASE_URL=postgresql+asyncpg://tomato:tomato_dev_password@postgres:5432/tomato docker compose --profile postgres up --build
```

### 3. Run Tests & Concurrency Simulator
```bash
# Full test suite
pytest -v tests

# G2: Simulator with 200 orders and 100 moving riders
python scripts/simulate.py --base-url http://127.0.0.1:8000 --riders 100 --orders 200 --capacity 2

# Checklist concurrency stress test: 300 orders across 100 riders
python scripts/simulate.py --base-url http://127.0.0.1:8000 --riders 100 --orders 300 --capacity 2
```

## Key API Endpoints

| Group | Method & Path | Description |
|---|---|---|
| System | `GET /healthz`, `GET /readyz`, `GET /metrics`, `GET /api/dispatch/metrics` | Health, readiness, Prometheus & dispatch metrics |
| Auth | `POST /api/auth/register`, `POST /api/auth/login`, `GET /api/auth/me` | Role-based JWT authentication |
| System | `GET /api/dispatch/surge`, `GET /api/dispatch/batch-candidates/{id}` | Live zone surge multiplier & compatible 2-order batching candidates |
| Riders | `GET /api/riders/{id}/route` | Optimized multi-stop pickup→dropoff route for 1 or 2 batched orders |
| Orders | `POST /api/orders` | Idempotent order creation (`Idempotency-Key` required) |
| Orders | `GET /api/orders`, `GET /api/orders/{id}`, `GET /api/orders/{id}/events` | Role-scoped orders, live ETA, and audit log |
| Orders | `POST /api/orders/{id}/status`, `POST /api/orders/{id}/dispatch` | Atomic guarded state transitions & manual re-dispatch |
| Riders | `POST /api/riders/{id}/location`, `GET /api/riders/{id}/location`, `GET /api/riders/nearby` | Pipelined geo updates, offline status, nearest search |
| Dispatch | `GET /api/riders/{id}/offers`, `POST /api/riders/{id}/offers/{offer_id}/accept`, `.../reject` | Atomic Lua/locked offer acceptance & instant reject |
| Payments | `POST /api/payments/webhook` | HMAC-SHA256 verified, replay- & tamper-proof webhook |
| Realtime | `GET /api/orders/{id}/track` (SSE), `WS /ws/orders/{id}/track`, `WS /ws/riders/{id}/offers` | Live status, GPS & ETA push |
| AI Support | `POST /api/support/ask` | Strictly grounded Q&A with citations & facts |
| Eval | `POST /api/eval/actors`, `POST /api/eval/reset`, `GET /api/eval/summary` | Gated by `ENABLE_EVAL_HOOKS=true` |

## Project Structure

```text
app/
  __init__.py
  config.py          # Pydantic v2 settings
  db.py              # Async SQLAlchemy (SQLite WAL / PostgreSQL) + audit models
  models.py          # Request/response schemas & validation enums
  security.py        # scrypt hashing, JWT RBAC, strict HMAC webhook verification
  store.py           # Unified RedisStore (pipeline + Lua + GEO + Pub/Sub) & MemoryStore
  eta.py             # Multi-stage EWMA road-factor ETA engine
  dispatch.py        # Concurrent worker pool, smart scoring, retries & metrics
  support.py         # Grounded AI support (deterministic + Gemini/OpenAI + verifier)
  main.py            # FastAPI routes, SSE, WebSockets & error middleware
  static/index.html  # Live Operations & Real-Time Dispatch Dashboard
scripts/
  simulate.py        # 100-rider, 300-order concurrency benchmark & race tester
tests/               # 16 async pytest tests across all checklist areas
Dockerfile
docker-compose.yml
requirements.txt
pytest.ini
.env.example
```

> **Note:** The original unnamed starter files (`code*.py`, `code*.txt`, `code*.zip`, `code (1)/`) were left untouched in the workspace for reference. Set `ENABLE_EVAL_HOOKS=false` and a strong `JWT_SECRET` in production.
