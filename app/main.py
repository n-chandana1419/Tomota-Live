import asyncio
import hashlib
import json
import logging
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError

from app.config import settings
from app.db import Actor, IdempotencyRecord, Order, OrderEvent, SessionLocal, WebhookEvent, init_db, write_lock
from app.dispatch import dispatch_engine, record_order_event
from app.eta import compute_eta
from app.pricing import build_optimized_route, compute_surge_snapshot, evaluate_batch_compatibility
from app.rate_limit import client_rate_limit_key, is_rate_limit_exempt, rate_limit_response, rate_limiter
from app.models import (
    CreateOrderReq,
    EvalActorsReq,
    LocationReq,
    LoginReq,
    RegisterReq,
    StatusReq,
    SupportReq,
    TokenResponse,
)
from app.security import (
    api_error,
    create_token,
    decode_token,
    get_current_user,
    get_user_for_stream,
    hash_password,
    require_roles,
    sign_webhook_payload,
    verify_password,
    verify_webhook_signature,
)
from app.store import close_store, get_store, init_store
from app.support import answer_support_question

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger(__name__)

# Valid order state machine transitions
ALLOWED_TRANSITIONS: dict[str, set[str]] = {
    "PLACED": {"ACCEPTED", "CANCELLED"},
    "ACCEPTED": {"READY", "CANCELLED"},
    "READY": {"PICKED_UP", "CANCELLED"},
    "PICKED_UP": {"DELIVERED"},
    "DELIVERED": set(),
    "CANCELLED": set(),
}

# Role-based transition permissions
ROLE_ALLOWED_TARGETS: dict[str, set[str]] = {
    "customer": {"CANCELLED"},
    "restaurant": {"ACCEPTED", "READY", "CANCELLED"},
    "rider": {"PICKED_UP", "DELIVERED"},
    "admin": {"ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"},
}

ALLOWED_WEBHOOK_TYPES = {"payment.succeeded", "payment.failed", "payment.refunded"}
STATIC_DIR = Path(__file__).parent / "static"


def _iso(dt: datetime | None) -> str | None:
    if not dt:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.isoformat()


def _serialize_order(order: Order, eta: dict[str, Any] | None = None, rider_loc: dict[str, Any] | None = None) -> dict[str, Any]:
    data: dict[str, Any] = {
        "id": order.id,
        "customer_id": order.customer_id,
        "restaurant_id": order.restaurant_id,
        "rider_id": order.rider_id,
        "status": order.status,
        "payment_status": order.payment_status,
        "total": order.total,
        "items": json.loads(order.items_json or "[]"),
        "pickup": {"lat": order.pickup_lat, "lng": order.pickup_lng},
        "dropoff": {"lat": order.dropoff_lat, "lng": order.dropoff_lng},
        "version": order.version,
        "dispatch_attempts": order.dispatch_attempts,
        "created_at": _iso(order.created_at),
        "paid_at": _iso(order.paid_at),
        "accepted_at": _iso(order.accepted_at),
        "ready_at": _iso(order.ready_at),
        "assigned_at": _iso(order.assigned_at),
        "picked_up_at": _iso(order.picked_up_at),
        "delivered_at": _iso(order.delivered_at),
        "cancelled_at": _iso(order.cancelled_at),
        "updated_at": _iso(order.updated_at),
    }
    if eta is not None:
        data["eta"] = eta
        data["eta_seconds"] = eta.get("eta_seconds")
    if rider_loc is not None:
        data["rider_location"] = rider_loc
    return data


def _check_order_access(order: Order, user: dict[str, Any]) -> None:
    role = user.get("role")
    sub = user.get("sub")
    if role == "admin":
        return
    if role == "customer" and order.customer_id == sub:
        return
    if role == "restaurant" and order.restaurant_id == sub:
        return
    if role == "rider" and order.rider_id == sub:
        return
    raise api_error(403, "FORBIDDEN", "You do not have access to this order")


def _check_rider_access(rider_id: str, user: dict[str, Any]) -> None:
    if user.get("role") == "admin" or user.get("sub") == rider_id:
        return
    raise api_error(403, "FORBIDDEN", "You can only act on your own rider account")


def _hash_payload(obj: Any) -> str:
    canonical = json.dumps(obj, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await init_db()
    await init_store()
    dispatch_engine.start(settings.dispatch_workers)
    logger.info("Tomato Live Backend started (env=%s, store=%s, sqlite=%s)", settings.app_env, get_store().backend_name, settings.is_sqlite())
    yield
    await dispatch_engine.stop()
    await close_store()


openapi_tags = [
    {"name": "System", "description": "Health, readiness, metrics, and live dashboard"},
    {"name": "Auth", "description": "Registration, login, and role-based JWT tokens"},
    {"name": "Orders", "description": "Idempotent order creation, state machine, and audit history"},
    {"name": "Riders", "description": "Pipelined geo-location pings, offline detection, and atomic offer acceptance"},
    {"name": "Payments", "description": "HMAC-SHA256 verified, replay-proof payment webhooks"},
    {"name": "Realtime", "description": "SSE and WebSocket live order tracking and rider offer push"},
    {"name": "AI Support", "description": "Strictly grounded order Q&A with hallucination protection"},
    {"name": "Eval", "description": "Test harness and simulation hooks (gated by ENABLE_EVAL_HOOKS)"},
]

app = FastAPI(
    title="Tomato Live Backend",
    version="2.0.0",
    description=(
        "Production-grade food delivery backend featuring RBAC auth, idempotent orders, "
        "atomic state machine, pipelined geo-location store, concurrency-safe dispatch "
        "(zero double assignments), real-time SSE/WebSocket tracking with EWMA ETA, "
        "HMAC replay-proof webhooks, grounded AI support, and a live operations dashboard."
    ),
    docs_url="/docs",
    redoc_url="/redoc",
    openapi_tags=openapi_tags,
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origin_list(),
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def request_context_middleware(request: Request, call_next):
    request_id = request.headers.get("X-Request-Id") or uuid.uuid4().hex[:16]
    request.state.request_id = request_id
    rl_headers: dict[str, str] = {}

    # Bonus: Sliding-window rate limiting on API routes
    if settings.rate_limit_enabled and not is_rate_limit_exempt(request.url.path):
        allowed, rl_info = rate_limiter.check(client_rate_limit_key(request), request.url.path)
        if not allowed:
            return rate_limit_response(rl_info, request_id)
        rl_headers = {
            "X-RateLimit-Limit": str(rl_info["limit"]),
            "X-RateLimit-Remaining": str(rl_info["remaining"]),
            "X-RateLimit-Reset": str(rl_info["reset_seconds"]),
        }

    start = time.perf_counter()
    response = await call_next(request)
    response.headers["X-Request-Id"] = request_id
    response.headers["X-Response-Time-Ms"] = f"{(time.perf_counter() - start) * 1000:.2f}"
    for k, v in rl_headers.items():
        response.headers[k] = v
    return response


@app.exception_handler(HTTPException)
async def http_exception_handler(request: Request, exc: HTTPException):
    req_id = getattr(request.state, "request_id", None)
    if isinstance(exc.detail, dict) and "error" in exc.detail:
        body = {"error": {**exc.detail["error"], "request_id": req_id}}
        # Preserve top-level keys like status/event_id for webhook duplicate responses if present
        for k, v in exc.detail.items():
            if k != "error":
                body[k] = v
        return JSONResponse(status_code=exc.status_code, content=body)
    return JSONResponse(
        status_code=exc.status_code,
        content={"error": {"code": f"HTTP_{exc.status_code}", "message": str(exc.detail), "details": None, "request_id": req_id}},
    )


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    req_id = getattr(request.state, "request_id", None)
    return JSONResponse(
        status_code=422,
        content={
            "error": {
                "code": "VALIDATION_ERROR",
                "message": "Request validation failed",
                "details": exc.errors(),
                "request_id": req_id,
            }
        },
    )


@app.exception_handler(Exception)
async def unhandled_exception_handler(request: Request, exc: Exception):
    req_id = getattr(request.state, "request_id", None)
    logger.exception("Unhandled error request_id=%s", req_id)
    return JSONResponse(
        status_code=500,
        content={
            "error": {
                "code": "INTERNAL_SERVER_ERROR",
                "message": "An unexpected internal error occurred",
                "details": None,
                "request_id": req_id,
            }
        },
    )


if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


# ---------------------------------------------------------------------------
# System & Observability
# ---------------------------------------------------------------------------

@app.get("/", include_in_schema=False)
async def dashboard_home():
    index_path = STATIC_DIR / "index.html"
    if index_path.exists():
        return FileResponse(index_path)
    return {"name": settings.app_name, "version": "2.0.0", "docs": "/docs"}


@app.get("/healthz", tags=["System"])
async def healthz():
    store = get_store()
    return {
        "status": "ok",
        "version": "2.0.0",
        "store_backend": store.backend_name,
        "db_dialect": "sqlite" if settings.is_sqlite() else "postgres",
    }


@app.get("/readyz", tags=["System"])
async def readyz():
    store = get_store()
    db_ok = False
    store_ok = False
    try:
        async with SessionLocal() as db:
            await db.execute(select(func.count(Order.id)))
            db_ok = True
    except Exception:
        pass
    try:
        store_ok = await store.ping()
    except Exception:
        pass
    if not (db_ok and store_ok):
        return JSONResponse(status_code=503, content={"status": "not_ready", "db": db_ok, "store": store_ok})
    return {"status": "ready", "db": db_ok, "store": store_ok, "store_backend": store.backend_name}


@app.get("/api/dispatch/metrics", tags=["System"])
async def get_dispatch_metrics():
    store = get_store()
    store_stats = await store.get_stats()
    async with SessionLocal() as db:
        status_rows = (await db.execute(select(Order.status, func.count(Order.id)).group_by(Order.status))).all()
        by_status = {s: c for s, c in status_rows}
        total_orders = sum(by_status.values())
        assigned_orders = (await db.execute(select(func.count(Order.id)).where(Order.rider_id.is_not(None)))).scalar() or 0
        unassigned_ready = (await db.execute(select(func.count(Order.id)).where(Order.status == "READY", Order.rider_id.is_(None)))).scalar() or 0
        # Check live rider load vs DB active orders for integrity
        active_by_rider_rows = (
            await db.execute(
                select(Order.rider_id, func.count(Order.id))
                .where(Order.rider_id.is_not(None), Order.status.in_(("READY", "PICKED_UP")))
                .group_by(Order.rider_id)
            )
        ).all()
        rider_caps_rows = (await db.execute(select(Actor.id, Actor.capacity).where(Actor.role == "rider"))).all()
        caps = {rid: cap for rid, cap in rider_caps_rows}
        over_capacity = sum(1 for rid, cnt in active_by_rider_rows if cnt > caps.get(rid, 2))
    return {
        "dispatch": dispatch_engine.metrics.snapshot(),
        "queue_depth": dispatch_engine.queue.qsize(),
        "in_flight": len(dispatch_engine.in_flight),
        "store": store_stats,
        "surge": compute_surge_snapshot(unassigned_ready, store_stats.get("riders_online", 0)),
        "rate_limit": rate_limiter.stats(),
        "orders": {
            "total": total_orders,
            "by_status": by_status,
            "assigned": assigned_orders,
            "unassigned_ready": unassigned_ready,
            "riders_over_capacity": over_capacity,
        },
    }


@app.get("/api/dispatch/surge", tags=["System"])
async def get_zone_surge(
    lat: float = Query(default=17.4486, ge=-90.0, le=90.0),
    lng: float = Query(default=78.3908, ge=-180.0, le=180.0),
):
    """Returns real-time demand/supply surge multiplier & batching recommendation for a zone."""
    from app.store import haversine_km
    store = get_store()
    async with SessionLocal() as db:
        rows = (await db.execute(select(Order).where(Order.status.in_(("ACCEPTED", "READY")), Order.rider_id.is_(None)))).scalars().all()
        rider_rows = (await db.execute(select(Actor.id, Actor.capacity).where(Actor.role == "rider"))).all()
        caps = {rid: cap for rid, cap in rider_rows}
    demand = sum(1 for o in rows if haversine_km(lat, lng, o.pickup_lat, o.pickup_lng) <= settings.dispatch_radius_km)
    supply = len(await store.nearest_riders(lat, lng, settings.dispatch_radius_km, count=300, capacities=caps if caps else None))
    snap = compute_surge_snapshot(demand, supply)
    return {"zone": {"lat": lat, "lng": lng, "radius_km": settings.dispatch_radius_km}, **snap}


@app.get("/api/dispatch/batch-candidates/{order_id}", tags=["System"])
async def get_batch_candidates(order_id: str, user: dict[str, Any] = Depends(require_roles("admin", "restaurant"))):
    """Lists active riders carrying 1 order whose route is compatible for batching this order."""
    async with SessionLocal() as db:
        target = await db.get(Order, order_id)
        if not target:
            raise api_error(404, "NOT_FOUND", "Order not found")
        active = (
            await db.execute(
                select(Order).where(
                    Order.id != order_id,
                    Order.rider_id.is_not(None),
                    Order.status.in_(("READY", "PICKED_UP")),
                )
            )
        ).scalars().all()
        rider_rows = (await db.execute(select(Actor.id, Actor.capacity).where(Actor.role == "rider"))).all()
        caps = {rid: cap for rid, cap in rider_rows}

    by_rider: dict[str, list[Order]] = {}
    for o in active:
        by_rider.setdefault(o.rider_id, []).append(o)

    target_d = {
        "id": target.id,
        "pickup_lat": target.pickup_lat,
        "pickup_lng": target.pickup_lng,
        "dropoff_lat": target.dropoff_lat,
        "dropoff_lng": target.dropoff_lng,
    }
    candidates = []
    for rid, orders in by_rider.items():
        if len(orders) != 1 or caps.get(rid, 2) < 2:
            continue
        existing = orders[0]
        compat = evaluate_batch_compatibility(
            {
                "id": existing.id,
                "pickup_lat": existing.pickup_lat,
                "pickup_lng": existing.pickup_lng,
                "dropoff_lat": existing.dropoff_lat,
                "dropoff_lng": existing.dropoff_lng,
            },
            target_d,
        )
        candidates.append({"rider_id": rid, "existing_order_id": existing.id, **compat})
    candidates.sort(key=lambda x: (not x["compatible"], -x["score_bonus"], x["detour_km"]))
    return {"order_id": order_id, "batching_enabled": settings.batching_enabled, "candidates": candidates}


@app.get("/metrics", response_class=PlainTextResponse, tags=["System"])
async def prometheus_metrics():
    snap = dispatch_engine.metrics.snapshot()
    store_stats = await get_store().get_stats()
    lines = [
        "# HELP tomato_dispatch_orders_enqueued Total orders enqueued for dispatch",
        "# TYPE tomato_dispatch_orders_enqueued counter",
        f"tomato_dispatch_orders_enqueued {snap['orders_enqueued']}",
        "# HELP tomato_dispatch_offers_sent Total rider offers sent",
        "# TYPE tomato_dispatch_offers_sent counter",
        f"tomato_dispatch_offers_sent {snap['offers_sent']}",
        "# HELP tomato_dispatch_offers_accepted Total rider offers accepted",
        "# TYPE tomato_dispatch_offers_accepted counter",
        f"tomato_dispatch_offers_accepted {snap['offers_accepted']}",
        "# HELP tomato_dispatch_offers_rejected Total rider offers rejected",
        "# TYPE tomato_dispatch_offers_rejected counter",
        f"tomato_dispatch_offers_rejected {snap['offers_rejected']}",
        "# HELP tomato_dispatch_double_assignments_prevented Race conditions blocked atomically",
        "# TYPE tomato_dispatch_double_assignments_prevented counter",
        f"tomato_dispatch_double_assignments_prevented {snap['double_assignments_prevented']}",
        "# HELP tomato_dispatch_rollbacks Compensating rollbacks performed",
        "# TYPE tomato_dispatch_rollbacks counter",
        f"tomato_dispatch_rollbacks {snap['rollbacks']}",
        "# HELP tomato_dispatch_queue_depth Current dispatch queue depth",
        "# TYPE tomato_dispatch_queue_depth gauge",
        f"tomato_dispatch_queue_depth {dispatch_engine.queue.qsize()}",
        "# HELP tomato_riders_online Currently online riders",
        "# TYPE tomato_riders_online gauge",
        f"tomato_riders_online {store_stats.get('riders_online', 0)}",
        "# HELP tomato_riders_total Total tracked riders",
        "# TYPE tomato_riders_total gauge",
        f"tomato_riders_total {store_stats.get('riders_tracked', 0)}",
        "# HELP tomato_dispatch_assign_latency_avg_ms Average assignment latency in ms",
        "# TYPE tomato_dispatch_assign_latency_avg_ms gauge",
        f"tomato_dispatch_assign_latency_avg_ms {snap['assign_latency_avg_ms']}",
        "# HELP tomato_dispatch_batched_assignments Orders batched onto an existing rider route",
        "# TYPE tomato_dispatch_batched_assignments counter",
        f"tomato_dispatch_batched_assignments {snap['batched_assignments']}",
        "# HELP tomato_rate_limit_blocked_total Requests rejected with HTTP 429",
        "# TYPE tomato_rate_limit_blocked_total counter",
        f"tomato_rate_limit_blocked_total {rate_limiter.total_blocked}",
    ]
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------
# Auth Endpoints
# ---------------------------------------------------------------------------

@app.post("/api/auth/register", response_model=TokenResponse, status_code=201, tags=["Auth"])
async def register(req: RegisterReq):
    prefix = {"customer": "cust", "restaurant": "rest", "rider": "rider", "admin": "admin"}[req.role.value]
    actor_id = f"{prefix}_{uuid.uuid4().hex[:8]}"
    async with write_lock():
        async with SessionLocal() as db:
            exists = (await db.execute(select(Actor).where(Actor.email == req.email))).scalar_one_or_none()
            if exists:
                raise api_error(409, "EMAIL_EXISTS", "An account with this email already exists")
            actor = Actor(
                id=actor_id,
                role=req.role.value,
                name=req.name or actor_id,
                email=req.email,
                password_hash=hash_password(req.password),
                capacity=req.capacity if req.role.value == "rider" else 1,
            )
            db.add(actor)
            await db.commit()
    dispatch_engine.invalidate_capacity_cache()
    token = create_token(actor_id, req.role.value, actor.capacity, actor.name)
    return TokenResponse(access_token=token, actor_id=actor_id, role=req.role.value, capacity=actor.capacity)


@app.post("/api/auth/login", response_model=TokenResponse, tags=["Auth"])
async def login(req: LoginReq):
    email = req.email.strip().lower()
    async with SessionLocal() as db:
        actor = (await db.execute(select(Actor).where(Actor.email == email))).scalar_one_or_none()
        if not actor or not verify_password(req.password, actor.password_hash):
            raise api_error(401, "INVALID_CREDENTIALS", "Invalid email or password")
    token = create_token(actor.id, actor.role, actor.capacity, actor.name)
    return TokenResponse(access_token=token, actor_id=actor.id, role=actor.role, capacity=actor.capacity)


@app.get("/api/auth/me", tags=["Auth"])
async def me(user: dict[str, Any] = Depends(get_current_user)):
    return {
        "actor_id": user["sub"],
        "role": user["role"],
        "capacity": user.get("capacity", 2),
        "name": user.get("name"),
    }


# ---------------------------------------------------------------------------
# Eval / Simulation Hooks (gated by ENABLE_EVAL_HOOKS=true)
# ---------------------------------------------------------------------------

def _require_eval_enabled() -> None:
    if not settings.enable_eval_hooks:
        raise api_error(403, "EVAL_DISABLED", "Enable ENABLE_EVAL_HOOKS=true to use test/eval hooks")


@app.post("/api/eval/actors", tags=["Eval"])
async def eval_actors(req: EvalActorsReq):
    _require_eval_enabled()
    base_lat = req.near.lat
    base_lng = req.near.lng
    store = get_store()
    riders, restaurants, customers = [], [], []
    async with write_lock():
        async with SessionLocal() as db:
            for i in range(req.riders):
                rid = f"rider_{uuid.uuid4().hex[:8]}"
                db.add(Actor(id=rid, role="rider", name=f"Rider {i+1}", capacity=req.rider_capacity))
                riders.append({"id": rid, "token": create_token(rid, "rider", req.rider_capacity), "capacity": req.rider_capacity})
            for i in range(req.restaurants):
                cid = f"rest_{uuid.uuid4().hex[:8]}"
                db.add(Actor(id=cid, role="restaurant", name=f"Restaurant {i+1}", capacity=1))
                restaurants.append({"id": cid, "token": create_token(cid, "restaurant")})
            for i in range(req.customers):
                uid = f"cust_{uuid.uuid4().hex[:8]}"
                db.add(Actor(id=uid, role="customer", name=f"Customer {i+1}", capacity=1))
                customers.append({"id": uid, "token": create_token(uid, "customer")})
            await db.commit()
    dispatch_engine.invalidate_capacity_cache()

    # Seed rider locations in parallel grid around base coordinates
    cols = max(1, int(req.riders ** 0.5))
    ping_tasks = []
    for i, rinfo in enumerate(riders):
        lat = base_lat + ((i % cols) - cols / 2) * 0.0022
        lng = base_lng + ((i // cols) - cols / 2) * 0.0022
        ping_tasks.append(store.ping_rider_location(rinfo["id"], lat, lng))
    await asyncio.gather(*ping_tasks)

    admin_token = create_token("admin_eval", "admin", 99, "Eval Admin")
    return {
        "riders": riders,
        "restaurants": restaurants,
        "customers": customers,
        "admin": {"id": "admin_eval", "token": admin_token},
    }


@app.post("/api/eval/sign-webhook", tags=["Eval"])
async def eval_sign_webhook(request: Request):
    """Demo helper for signing webhook payloads cleanly inside the live dashboard."""
    _require_eval_enabled()
    raw = await request.body()
    sig = sign_webhook_payload(raw)
    return {"X-Signature": sig}


@app.post("/api/eval/riders/{rider_id}/offline", tags=["Eval"])
async def eval_mark_offline(rider_id: str):
    _require_eval_enabled()
    await get_store().mark_rider_offline(rider_id)
    return {"rider_id": rider_id, "online": False}


@app.post("/api/eval/reset", tags=["Eval"])
async def eval_reset():
    _require_eval_enabled()
    async with write_lock():
        async with SessionLocal() as db:
            for model in (OrderEvent, WebhookEvent, IdempotencyRecord, Order, Actor):
                await db.execute(model.__table__.delete())
            await db.commit()
    await get_store().reset()
    dispatch_engine.reset_metrics()
    dispatch_engine.invalidate_capacity_cache()
    rate_limiter.reset()
    return {"status": "reset"}


@app.get("/api/eval/summary", tags=["Eval"])
async def eval_summary():
    _require_eval_enabled()
    async with SessionLocal() as db:
        orders = (await db.execute(select(Order))).scalars().all()
        riders = (await db.execute(select(Actor).where(Actor.role == "rider"))).scalars().all()
        caps = {r.id: r.capacity for r in riders}
        # Audit order_events for any double assignments
        assigned_events = (
            await db.execute(
                select(OrderEvent.order_id, func.count(OrderEvent.id))
                .where(OrderEvent.event_type == "RIDER_ASSIGNED")
                .group_by(OrderEvent.order_id)
            )
        ).all()
        double_assigned = [oid for oid, cnt in assigned_events if cnt > 1]
        active_load: dict[str, int] = {}
        for o in orders:
            if o.rider_id and o.status in ("READY", "PICKED_UP"):
                active_load[o.rider_id] = active_load.get(o.rider_id, 0) + 1
        over_cap = [rid for rid, cnt in active_load.items() if cnt > caps.get(rid, 2)]
    return {
        "total_orders": len(orders),
        "assigned_orders": sum(1 for o in orders if o.rider_id),
        "delivered_orders": sum(1 for o in orders if o.status == "DELIVERED"),
        "double_assigned_orders": double_assigned,
        "double_assignment_count": len(double_assigned),
        "riders_over_capacity": over_cap,
        "dispatch_metrics": dispatch_engine.metrics.snapshot(),
    }


# ---------------------------------------------------------------------------
# Orders & State Machine
# ---------------------------------------------------------------------------

@app.post("/api/orders", status_code=201, tags=["Orders"])
async def create_order(
    req: CreateOrderReq,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    user: dict[str, Any] = Depends(require_roles("customer", "admin")),
):
    if not idempotency_key or not idempotency_key.strip():
        raise api_error(400, "MISSING_IDEMPOTENCY_KEY", "Idempotency-Key header is required")
    key = idempotency_key.strip()
    scope = user["sub"]
    req_hash = _hash_payload(req.model_dump(mode="json"))

    async with write_lock():
        async with SessionLocal() as db:
            existing = await db.get(IdempotencyRecord, (scope, key))
            if existing:
                if existing.request_hash != req_hash:
                    raise api_error(
                        409,
                        "IDEMPOTENCY_KEY_CONFLICT",
                        "Idempotency-Key was already used with a different request payload",
                    )
                response.status_code = 200
                response.headers["X-Idempotent-Replay"] = "true"
                return json.loads(existing.response_json)

            order_id = f"ord_{uuid.uuid4().hex[:12]}"
            now = datetime.now(timezone.utc)
            order = Order(
                id=order_id,
                customer_id=scope,
                restaurant_id=req.restaurant_id,
                status="PLACED",
                payment_status="PENDING",
                total=round(req.total, 2),
                items_json=json.dumps([it.model_dump() for it in req.items]),
                pickup_lat=req.pickup_lat,
                pickup_lng=req.pickup_lng,
                dropoff_lat=req.dropoff_lat,
                dropoff_lng=req.dropoff_lng,
                created_at=now,
                updated_at=now,
            )
            body = _serialize_order(order, eta=compute_eta(order, None))
            db.add(order)
            await record_order_event(
                db,
                order_id=order_id,
                event_type="ORDER_CREATED",
                to_status="PLACED",
                actor_id=scope,
                actor_role=user["role"],
                payload={"total": order.total, "restaurant_id": order.restaurant_id},
            )
            db.add(
                IdempotencyRecord(
                    scope=scope,
                    key=key,
                    order_id=order_id,
                    request_hash=req_hash,
                    status_code=201,
                    response_json=json.dumps(body),
                    created_at=now,
                )
            )
            try:
                await db.commit()
            except IntegrityError:
                await db.rollback()
                existing = await db.get(IdempotencyRecord, (scope, key))
                if existing and existing.request_hash == req_hash:
                    response.status_code = 200
                    response.headers["X-Idempotent-Replay"] = "true"
                    return json.loads(existing.response_json)
                raise api_error(409, "IDEMPOTENCY_KEY_CONFLICT", "Concurrent request used this Idempotency-Key")
            return body


@app.get("/api/orders", tags=["Orders"])
async def list_orders(
    status: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    user: dict[str, Any] = Depends(get_current_user),
):
    role, sub = user["role"], user["sub"]
    async with SessionLocal() as db:
        stmt = select(Order).order_by(Order.created_at.desc())
        if role == "customer":
            stmt = stmt.where(Order.customer_id == sub)
        elif role == "restaurant":
            stmt = stmt.where(Order.restaurant_id == sub)
        elif role == "rider":
            stmt = stmt.where(Order.rider_id == sub)
        if status:
            stmt = stmt.where(Order.status == status.upper())
        rows = (await db.execute(stmt.offset(offset).limit(limit))).scalars().all()
    store = get_store()
    out = []
    for o in rows:
        loc = await store.get_rider_location(o.rider_id) if o.rider_id else None
        out.append(_serialize_order(o, eta=compute_eta(o, loc), rider_loc=loc))
    return {"orders": out, "count": len(out), "offset": offset, "limit": limit}


@app.get("/api/orders/{order_id}", tags=["Orders"])
async def get_order(order_id: str, user: dict[str, Any] = Depends(get_current_user)):
    async with SessionLocal() as db:
        order = await db.get(Order, order_id)
        if not order:
            raise api_error(404, "NOT_FOUND", "Order not found")
        _check_order_access(order, user)
    loc = await get_store().get_rider_location(order.rider_id) if order.rider_id else None
    return _serialize_order(order, eta=compute_eta(order, loc), rider_loc=loc)


@app.get("/api/orders/{order_id}/events", tags=["Orders"])
async def get_order_events(order_id: str, user: dict[str, Any] = Depends(get_current_user)):
    async with SessionLocal() as db:
        order = await db.get(Order, order_id)
        if not order:
            raise api_error(404, "NOT_FOUND", "Order not found")
        _check_order_access(order, user)
        rows = (
            await db.execute(select(OrderEvent).where(OrderEvent.order_id == order_id).order_by(OrderEvent.id.asc()))
        ).scalars().all()
    return {
        "order_id": order_id,
        "events": [
            {
                "id": e.id,
                "event_type": e.event_type,
                "from_status": e.from_status,
                "to_status": e.to_status,
                "actor_id": e.actor_id,
                "actor_role": e.actor_role,
                "reason": e.reason,
                "payload": json.loads(e.payload_json or "{}"),
                "created_at": _iso(e.created_at),
            }
            for e in rows
        ],
    }


@app.post("/api/orders/{order_id}/status", tags=["Orders"])
async def update_order_status(
    order_id: str,
    req: StatusReq,
    user: dict[str, Any] = Depends(require_roles("customer", "restaurant", "rider", "admin")),
):
    target = req.status.value
    role, sub = user["role"], user["sub"]
    store = get_store()
    now = datetime.now(timezone.utc)
    release_rider_id: str | None = None

    async with write_lock():
        async with SessionLocal() as db:
            order = await db.get(Order, order_id)
            if not order:
                raise api_error(404, "NOT_FOUND", "Order not found")

            _check_order_access(order, user)

            if target not in ROLE_ALLOWED_TARGETS.get(role, set()):
                raise api_error(403, "ROLE_TRANSITION_FORBIDDEN", f"Role '{role}' cannot transition orders to {target}")

            if role == "customer" and target == "CANCELLED" and order.status not in ("PLACED", "ACCEPTED"):
                raise api_error(409, "INVALID_TRANSITION", "Customers can only cancel orders in PLACED or ACCEPTED status")

            if target == "ACCEPTED" and order.payment_status != "PAID":
                raise api_error(409, "PAYMENT_REQUIRED", "Order cannot be ACCEPTED before payment succeeds")

            if target == "PICKED_UP" and not order.rider_id:
                raise api_error(409, "NO_RIDER_ASSIGNED", "Order cannot be PICKED_UP before a rider is assigned")

            if target not in ALLOWED_TRANSITIONS.get(order.status, set()):
                raise api_error(409, "INVALID_TRANSITION", f"Cannot move {order.status} -> {target}")

            prev_status = order.status
            values: dict[str, Any] = {"status": target, "updated_at": now, "version": order.version + 1}
            if target == "ACCEPTED":
                values["accepted_at"] = now
            elif target == "READY":
                values["ready_at"] = now
            elif target == "PICKED_UP":
                values["picked_up_at"] = now
            elif target == "DELIVERED":
                values["delivered_at"] = now
                if order.rider_id and not order.load_released:
                    values["load_released"] = True
                    release_rider_id = order.rider_id
            elif target == "CANCELLED":
                values["cancelled_at"] = now
                if order.rider_id and not order.load_released:
                    values["load_released"] = True
                    release_rider_id = order.rider_id

            # Atomic optimistic lock update prevents racing status transitions
            res = await db.execute(
                update(Order)
                .where(Order.id == order_id, Order.status == prev_status, Order.version == order.version)
                .values(**values)
            )
            if res.rowcount == 0:
                await db.rollback()
                raise api_error(409, "STATE_CONFLICT", "Order status was modified concurrently; please retry")

            await record_order_event(
                db,
                order_id=order_id,
                event_type="STATUS_CHANGED",
                from_status=prev_status,
                to_status=target,
                actor_id=sub,
                actor_role=role,
                reason=req.reason,
            )
            await db.commit()
            updated = await db.get(Order, order_id)

    if release_rider_id:
        await store.release_rider_load(release_rider_id, order_id)

    loc = await store.get_rider_location(updated.rider_id) if updated and updated.rider_id else None
    eta = compute_eta(updated, loc) if updated else None
    await store.publish(
        f"order_events:{order_id}",
        json.dumps(
            {
                "type": "status",
                "order_id": order_id,
                "from_status": prev_status,
                "status": target,
                "rider_id": updated.rider_id if updated else None,
                "eta_seconds": eta.get("eta_seconds") if eta else None,
                "eta": eta,
                "ts": _iso(now),
            }
        ),
    )

    if target == "READY" and updated and not updated.rider_id:
        await dispatch_engine.enqueue(order_id)

    return _serialize_order(updated, eta=eta, rider_loc=loc)


@app.post("/api/orders/{order_id}/dispatch", tags=["Orders"])
async def trigger_dispatch(order_id: str, user: dict[str, Any] = Depends(require_roles("admin", "restaurant"))):
    async with SessionLocal() as db:
        order = await db.get(Order, order_id)
        if not order:
            raise api_error(404, "NOT_FOUND", "Order not found")
        _check_order_access(order, user)
        if order.status != "READY" or order.rider_id:
            raise api_error(409, "NOT_DISPATCHABLE", f"Order is {order.status}, rider_id={order.rider_id}")
    enqueued = await dispatch_engine.enqueue(order_id)
    return {"order_id": order_id, "enqueued": enqueued}


# ---------------------------------------------------------------------------
# Riders, Location Store & Dispatch Offers
# ---------------------------------------------------------------------------

@app.get("/api/riders", tags=["Riders"])
async def list_riders(user: dict[str, Any] = Depends(require_roles("admin"))):
    riders = await get_store().list_all_riders()
    return {"riders": riders, "count": len(riders)}


@app.get("/api/riders/nearby", tags=["Riders"])
async def get_nearby_riders(
    lat: float = Query(ge=-90.0, le=90.0),
    lng: float = Query(ge=-180.0, le=180.0),
    radius_km: float = Query(default=5.0, gt=0.0, le=50.0),
    count: int = Query(default=20, ge=1, le=200),
    user: dict[str, Any] = Depends(require_roles("admin", "restaurant", "customer")),
):
    riders = await get_store().nearest_riders(lat, lng, radius_km, count=count)
    return {"riders": riders, "count": len(riders)}


@app.post("/api/riders/{rider_id}/location", tags=["Riders"])
async def update_rider_location(
    rider_id: str,
    req: LocationReq,
    user: dict[str, Any] = Depends(require_roles("rider", "admin")),
):
    _check_rider_access(rider_id, user)
    store = get_store()
    loc = await store.ping_rider_location(
        rider_id,
        req.lat,
        req.lng,
        speed_kmh=req.speed_kmh,
        heading=req.heading,
        accuracy_m=req.accuracy_m,
        client_ts=req.client_ts,
    )
    await store.publish(f"rider_loc:{rider_id}", json.dumps({"type": "location", "rider_id": rider_id, **loc}))

    # Fan out updated location & recalculated ETA to all active orders assigned to this rider
    active_order_ids = await store.get_rider_active_orders(rider_id)
    if active_order_ids:
        async with SessionLocal() as db:
            for oid in active_order_ids:
                order = await db.get(Order, oid)
                if order and order.status in ("READY", "PICKED_UP") and order.rider_id == rider_id:
                    eta = compute_eta(order, {**loc, "online": True})
                    await store.publish(
                        f"order_events:{oid}",
                        json.dumps(
                            {
                                "type": "location",
                                "order_id": oid,
                                "rider_id": rider_id,
                                "status": order.status,
                                "location": {"lat": loc["lat"], "lng": loc["lng"], "speed_kmh": loc["speed_kmh"], "online": True},
                                "eta_seconds": eta.get("eta_seconds"),
                                "eta": eta,
                                "ts": datetime.now(timezone.utc).isoformat(),
                            }
                        ),
                    )
    return {
        "rider_id": rider_id,
        "lat": loc["lat"],
        "lng": loc["lng"],
        "speed_kmh": loc["speed_kmh"],
        "online": True,
    }


@app.get("/api/riders/{rider_id}/location", tags=["Riders"])
async def read_rider_location(rider_id: str, user: dict[str, Any] = Depends(get_current_user)):
    role, sub = user.get("role"), user.get("sub")
    if role != "admin" and sub != rider_id:
        async with SessionLocal() as db:
            q = select(Order.id).where(Order.rider_id == rider_id)
            if role == "customer":
                q = q.where(Order.customer_id == sub)
            elif role == "restaurant":
                q = q.where(Order.restaurant_id == sub)
            else:
                raise api_error(403, "FORBIDDEN", "Not authorized to inspect this rider's location")
            linked = (await db.execute(q.limit(1))).scalar_one_or_none()
            if not linked:
                raise api_error(403, "FORBIDDEN", "Not authorized to inspect this rider's location")
    store = get_store()
    loc = await store.get_rider_location(rider_id)
    if not loc:
        raise api_error(404, "RIDER_NOT_FOUND", "No location recorded for this rider")
    return {
        "rider_id": rider_id,
        **loc,
        "active_load": await store.get_rider_load(rider_id),
    }


@app.get("/api/riders/{rider_id}/offers", tags=["Riders"])
async def get_offers(rider_id: str, user: dict[str, Any] = Depends(require_roles("rider", "admin"))):
    _check_rider_access(rider_id, user)
    return {"rider_id": rider_id, "offers": await get_store().list_rider_offers(rider_id)}


@app.post("/api/riders/{rider_id}/offers/{offer_id}/accept", tags=["Riders"])
async def accept_offer(
    rider_id: str,
    offer_id: str,
    order_id: str | None = Query(default=None),
    user: dict[str, Any] = Depends(require_roles("rider", "admin")),
):
    _check_rider_access(rider_id, user)
    store = get_store()
    t0 = time.perf_counter()

    async with SessionLocal() as db:
        actor = await db.get(Actor, rider_id)
        capacity = actor.capacity if actor else user.get("capacity", 2)

    ok, result_or_reason = await store.atomic_accept_offer(offer_id, order_id or "", rider_id, capacity)
    if not ok:
        if result_or_reason == "ORDER_ALREADY_ASSIGNED":
            dispatch_engine.metrics.double_assignments_prevented += 1
        elif result_or_reason == "CAPACITY_EXCEEDED":
            dispatch_engine.metrics.capacity_rejections += 1
            if order_id:
                dispatch_engine.wake_order(order_id)
        raise api_error(409, "OFFER_REJECTED", result_or_reason)

    # Resolve authoritative order_id directly from the atomic store offer
    actual_order_id = result_or_reason
    order_id = actual_order_id

    now = datetime.now(timezone.utc)
    try:
        async with write_lock():
            async with SessionLocal() as db:
                order = await db.get(Order, order_id)
                if not order:
                    await store.rollback_assignment(order_id, rider_id)
                    dispatch_engine.metrics.rollbacks += 1
                    raise api_error(404, "NOT_FOUND", "Order not found")

                stmt = (
                    update(Order)
                    .where(Order.id == order_id, Order.rider_id.is_(None), Order.status == "READY")
                    .values(rider_id=rider_id, assigned_at=now, updated_at=now, version=Order.version + 1)
                )
                res = await db.execute(stmt)
                if res.rowcount == 0:
                    await db.rollback()
                    await store.rollback_assignment(order_id, rider_id)
                    dispatch_engine.metrics.db_conflicts += 1
                    dispatch_engine.metrics.rollbacks += 1
                    dispatch_engine.metrics.double_assignments_prevented += 1
                    raise api_error(409, "ALREADY_ASSIGNED", "Order already assigned or no longer READY")

                await record_order_event(
                    db,
                    order_id=order_id,
                    event_type="RIDER_ASSIGNED",
                    from_status="READY",
                    to_status="READY",
                    actor_id=rider_id,
                    actor_role="rider",
                    payload={"offer_id": offer_id},
                )
                await db.commit()
                updated = await db.get(Order, order_id)
    except HTTPException:
        raise
    except Exception:
        await store.rollback_assignment(order_id, rider_id)
        dispatch_engine.metrics.rollbacks += 1
        raise

    dispatch_engine.metrics.offers_accepted += 1
    dispatch_engine.metrics.assignments_completed += 1
    dispatch_engine.metrics.assign_latencies_ms.append((time.perf_counter() - t0) * 1000.0)
    dispatch_engine.wake_order(order_id)

    active_orders = await store.get_rider_active_orders(rider_id)
    is_batched = len(active_orders) >= 2
    if is_batched:
        dispatch_engine.metrics.batched_assignments += 1

    loc = await store.get_rider_location(rider_id)
    eta = compute_eta(updated, loc) if updated else None
    await store.publish(
        f"order_events:{order_id}",
        json.dumps(
            {
                "type": "assigned",
                "order_id": order_id,
                "rider_id": rider_id,
                "batched": is_batched,
                "status": updated.status if updated else "READY",
                "location": loc,
                "eta_seconds": eta.get("eta_seconds") if eta else None,
                "eta": eta,
                "ts": _iso(now),
            }
        ),
    )
    return {
        "order_id": order_id,
        "rider_id": rider_id,
        "status": "ASSIGNED",
        "batched": is_batched,
        "active_order_count": len(active_orders),
        "eta_seconds": eta.get("eta_seconds") if eta else None,
        "eta": eta,
    }


@app.get("/api/riders/{rider_id}/route", tags=["Riders"])
async def get_rider_route(rider_id: str, user: dict[str, Any] = Depends(require_roles("rider", "admin"))):
    """Returns optimized multi-stop pickup -> dropoff route for 1 or 2 batched orders."""
    _check_rider_access(rider_id, user)
    store = get_store()
    loc = await store.get_rider_location(rider_id)
    async with SessionLocal() as db:
        rows = (
            await db.execute(
                select(Order).where(
                    Order.rider_id == rider_id,
                    Order.status.in_(("READY", "PICKED_UP")),
                )
            )
        ).scalars().all()
    order_dicts = [
        {
            "id": o.id,
            "status": o.status,
            "pickup_lat": o.pickup_lat,
            "pickup_lng": o.pickup_lng,
            "dropoff_lat": o.dropoff_lat,
            "dropoff_lng": o.dropoff_lng,
        }
        for o in rows
    ]
    route = build_optimized_route(loc, order_dicts)
    return {"rider_id": rider_id, **route}


@app.post("/api/riders/{rider_id}/offers/{offer_id}/reject", tags=["Riders"])
async def reject_offer(
    rider_id: str,
    offer_id: str,
    user: dict[str, Any] = Depends(require_roles("rider", "admin")),
):
    _check_rider_access(rider_id, user)
    ok, order_id = await get_store().reject_offer(offer_id, rider_id)
    if not ok:
        raise api_error(404, "OFFER_NOT_FOUND", "Offer missing, expired, or belongs to another rider")
    dispatch_engine.metrics.offers_rejected += 1
    if order_id:
        dispatch_engine.wake_order(order_id)
    return {"offer_id": offer_id, "order_id": order_id, "status": "REJECTED"}


# ---------------------------------------------------------------------------
# Payment Webhook (HMAC + Timestamp Window + Replay & Amount Validation)
# ---------------------------------------------------------------------------

@app.post("/api/payments/webhook", tags=["Payments"])
async def payment_webhook(
    request: Request,
    x_signature: str | None = Header(default=None, alias="X-Signature"),
):
    raw_body = await request.body()
    verify_webhook_signature(raw_body, x_signature)

    try:
        event = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise api_error(400, "INVALID_JSON", "Webhook body must be valid UTF-8 JSON")

    event_id = event.get("id")
    event_type = event.get("type")
    data = event.get("data") or {}
    order_id = data.get("order_id")
    amount = data.get("amount")

    if not event_id or not isinstance(event_id, str):
        raise api_error(400, "MISSING_EVENT_ID", "Webhook payload must include string field 'id'")
    if event_type not in ALLOWED_WEBHOOK_TYPES:
        raise api_error(400, "UNSUPPORTED_EVENT_TYPE", f"Unsupported webhook event type '{event_type}'")
    if not order_id or not isinstance(order_id, str):
        raise api_error(400, "MISSING_ORDER_ID", "Webhook payload must include 'data.order_id'")

    payload_hash = hashlib.sha256(raw_body).hexdigest()
    now = datetime.now(timezone.utc)

    async with write_lock():
        async with SessionLocal() as db:
            if await db.get(WebhookEvent, event_id):
                raise HTTPException(
                    status_code=409,
                    detail={
                        "status": "duplicate_ignored",
                        "event_id": event_id,
                        "error": {"code": "REPLAYED_WEBHOOK", "message": "Webhook event has already been processed", "details": None},
                    },
                )

            order = await db.get(Order, order_id)
            if not order:
                raise api_error(404, "NOT_FOUND", "Order not found")

            # Tampered amount protection for payment.succeeded
            if event_type == "payment.succeeded" and amount is not None:
                try:
                    paid_amount = float(amount)
                except (TypeError, ValueError):
                    raise api_error(400, "INVALID_AMOUNT", "Webhook data.amount must be numeric")
                if abs(paid_amount - order.total) > 0.01:
                    raise api_error(
                        422,
                        "AMOUNT_MISMATCH",
                        f"Webhook amount ({paid_amount}) does not match order total ({order.total})",
                    )

            new_payment_status = order.payment_status
            if event_type == "payment.succeeded":
                new_payment_status = "PAID"
                order.payment_status = "PAID"
                order.paid_at = now
            elif event_type == "payment.failed" and order.payment_status != "PAID":
                new_payment_status = "FAILED"
                order.payment_status = "FAILED"
            elif event_type == "payment.refunded":
                new_payment_status = "REFUNDED"
                order.payment_status = "REFUNDED"
            order.updated_at = now

            db.add(
                WebhookEvent(
                    event_id=event_id,
                    event_type=event_type,
                    order_id=order_id,
                    amount=float(amount) if amount is not None else None,
                    payload_hash=payload_hash,
                    outcome="processed",
                    processed_at=now,
                )
            )
            await record_order_event(
                db,
                order_id=order_id,
                event_type="PAYMENT_WEBHOOK",
                actor_id="payment_gateway",
                actor_role="system",
                payload={"event_id": event_id, "type": event_type, "payment_status": new_payment_status, "amount": amount},
            )
            try:
                await db.commit()
            except IntegrityError:
                await db.rollback()
                raise HTTPException(
                    status_code=409,
                    detail={
                        "status": "duplicate_ignored",
                        "event_id": event_id,
                        "error": {"code": "REPLAYED_WEBHOOK", "message": "Webhook event has already been processed", "details": None},
                    },
                )

    await get_store().publish(
        f"order_events:{order_id}",
        json.dumps(
            {
                "type": "payment",
                "order_id": order_id,
                "payment_status": new_payment_status,
                "event_type": event_type,
                "ts": _iso(now),
            }
        ),
    )
    return {"status": "processed", "event_id": event_id, "order_id": order_id, "payment_status": new_payment_status}


# ---------------------------------------------------------------------------
# Realtime Tracking (SSE + WebSocket)
# ---------------------------------------------------------------------------

@app.get("/api/orders/{order_id}/track", tags=["Realtime"])
async def track_order_sse(
    order_id: str,
    user: dict[str, Any] | None = Depends(get_user_for_stream),
):
    store = get_store()
    async with SessionLocal() as db:
        order = await db.get(Order, order_id)
        if not order:
            raise api_error(404, "NOT_FOUND", "Order not found")
        if user is not None:
            _check_order_access(order, user)

    async def event_stream():
        pubsub = store.pubsub()
        await pubsub.subscribe(f"order_events:{order_id}")
        last_ping = time.monotonic()
        try:
            async with SessionLocal() as db:
                cur = await db.get(Order, order_id)
                if cur:
                    loc = await store.get_rider_location(cur.rider_id) if cur.rider_id else None
                    eta = compute_eta(cur, loc)
                    snap = {
                        "type": "snapshot",
                        "order_id": cur.id,
                        "status": cur.status,
                        "payment_status": cur.payment_status,
                        "rider_id": cur.rider_id,
                        "location": loc,
                        "eta_seconds": eta.get("eta_seconds"),
                        "eta": eta,
                    }
                    yield f"data: {json.dumps(snap)}\n\n"
                    if cur.status in ("DELIVERED", "CANCELLED"):
                        return

            while True:
                msg = await pubsub.get_message(timeout=1.0)
                if msg and msg.get("type") == "message":
                    raw = msg["data"]
                    yield f"data: {raw}\n\n"
                    try:
                        parsed = json.loads(raw)
                        if parsed.get("status") in ("DELIVERED", "CANCELLED"):
                            return
                    except Exception:
                        pass
                elif time.monotonic() - last_ping >= 15.0:
                    last_ping = time.monotonic()
                    yield ": heartbeat\n\n"
        except asyncio.CancelledError:
            return
        finally:
            await pubsub.unsubscribe(f"order_events:{order_id}")
            await pubsub.aclose()

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.websocket("/ws/orders/{order_id}/track")
async def track_order_ws(websocket: WebSocket, order_id: str, token: str | None = Query(default=None)):
    user = None
    if token:
        try:
            user = decode_token(token)
        except HTTPException:
            await websocket.close(code=4401)
            return
    async with SessionLocal() as db:
        order = await db.get(Order, order_id)
        if not order:
            await websocket.close(code=4404)
            return
        if user is not None:
            try:
                _check_order_access(order, user)
            except HTTPException:
                await websocket.close(code=4403)
                return

    await websocket.accept()
    store = get_store()
    pubsub = store.pubsub()
    await pubsub.subscribe(f"order_events:{order_id}")
    try:
        loc = await store.get_rider_location(order.rider_id) if order.rider_id else None
        eta = compute_eta(order, loc)
        await websocket.send_json(
            {
                "type": "snapshot",
                "order_id": order.id,
                "status": order.status,
                "payment_status": order.payment_status,
                "rider_id": order.rider_id,
                "location": loc,
                "eta_seconds": eta.get("eta_seconds"),
                "eta": eta,
            }
        )
        while True:
            msg = await pubsub.get_message(timeout=1.0)
            if msg and msg.get("type") == "message":
                await websocket.send_text(msg["data"])
    except WebSocketDisconnect:
        return
    finally:
        await pubsub.unsubscribe(f"order_events:{order_id}")
        await pubsub.aclose()


@app.websocket("/ws/riders/{rider_id}/offers")
async def rider_offers_ws(websocket: WebSocket, rider_id: str, token: str | None = Query(default=None)):
    if not token:
        await websocket.close(code=4401)
        return
    try:
        user = decode_token(token)
        _check_rider_access(rider_id, user)
    except HTTPException:
        await websocket.close(code=4403)
        return

    await websocket.accept()
    store = get_store()
    pubsub = store.pubsub()
    await pubsub.subscribe(f"rider_offers:{rider_id}")
    try:
        existing = await store.list_rider_offers(rider_id)
        await websocket.send_json({"type": "snapshot", "offers": existing})
        while True:
            msg = await pubsub.get_message(timeout=1.0)
            if msg and msg.get("type") == "message":
                await websocket.send_text(msg["data"])
    except WebSocketDisconnect:
        return
    finally:
        await pubsub.unsubscribe(f"rider_offers:{rider_id}")
        await pubsub.aclose()


# ---------------------------------------------------------------------------
# Grounded AI Support
# ---------------------------------------------------------------------------

@app.post("/api/support/ask", tags=["AI Support"])
async def support_ask(req: SupportReq, user: dict[str, Any] = Depends(get_current_user)):
    async with SessionLocal() as db:
        order = await db.get(Order, req.order_id)
        if order:
            _check_order_access(order, user)
            events = (
                await db.execute(select(OrderEvent).where(OrderEvent.order_id == req.order_id).order_by(OrderEvent.id.asc()))
            ).scalars().all()
        else:
            events = []
    return await answer_support_question(order, req.question, events=events)
