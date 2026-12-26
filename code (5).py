import asyncio
import json
import uuid
from contextlib import asynccontextmanager
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field
from sqlalchemy import select, update
from app.config import settings
from app.db import Actor, IdempotencyRecord, Order, SessionLocal, WebhookEvent, init_db
from app.redis_store import (
    atomic_accept_offer,
    create_offer,
    get_rider_location,
    haversine_km,
    list_rider_offers,
    nearest_riders,
    ping_rider_location,
    r as redis_client,
)
from app.security import api_error, create_token, get_current_user, require_roles, verify_webhook_signature
from app.support import answer_support_question

ALLOWED_TRANSITIONS = {
    "PLACED": {"ACCEPTED", "CANCELLED"},
    "ACCEPTED": {"READY", "CANCELLED"},
    "READY": {"PICKED_UP", "CANCELLED"},
    "PICKED_UP": {"DELIVERED"},
    "DELIVERED": set(),
    "CANCELLED": set(),
}

dispatch_queue: asyncio.Queue[str] = asyncio.Queue()


async def dispatch_worker() -> None:
    while True:
        order_id = await dispatch_queue.get()
        try:
            async with SessionLocal() as db:
                order = await db.get(Order, order_id)
                if not order or order.status != "READY" or order.rider_id:
                    continue
                candidates = await nearest_riders(order.pickup_lat, order.pickup_lng, settings.dispatch_radius_km)
                for rider_id in candidates:
                    offer_id = f"off_{uuid.uuid4().hex[:12]}"
                    await create_offer(offer_id, order.id, rider_id)
                    await asyncio.sleep(min(settings.offer_ttl_seconds, 2))
                    async with SessionLocal() as check_db:
                        refreshed = await check_db.get(Order, order_id)
                        if refreshed and refreshed.rider_id:
                            break
        finally:
            dispatch_queue.task_done()


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    worker_task = asyncio.create_task(dispatch_worker())
    yield
    worker_task.cancel()


app = FastAPI(title="Tomato Live Backend", version="1.0.0", docs_url="/docs", lifespan=lifespan)


class CreateOrderReq(BaseModel):
    restaurant_id: str
    total: float = Field(gt=0)
    pickup_lat: float = 17.4486
    pickup_lng: float = 78.3908
    dropoff_lat: float = 17.4400
    dropoff_lng: float = 78.3800


class StatusReq(BaseModel):
    status: str


class LocationReq(BaseModel):
    lat: float
    lng: float


class EvalActorsReq(BaseModel):
    riders: int = Field(ge=1, le=200)
    restaurants: int = Field(ge=1, le=50)
    customers: int = Field(ge=1, le=200)
    near: dict[str, float]
    rider_capacity: int = Field(default=2, ge=1, le=10)


class SupportReq(BaseModel):
    order_id: str
    question: str


@app.get("/healthz")
async def healthz():
    return {"status": "ok"}


@app.post("/api/eval/actors")
async def eval_actors(req: EvalActorsReq):
    if not settings.enable_eval_hooks:
        raise api_error(403, "EVAL_DISABLED", "Enable ENABLE_EVAL_HOOKS=true to use test hooks")
    base_lat = req.near["lat"]
    base_lng = req.near["lng"]
    riders, restaurants, customers = [], [], []
    async with SessionLocal() as db:
        for i in range(req.riders):
            rid = f"rider_{uuid.uuid4().hex[:8]}"
            db.add(Actor(id=rid, role="rider", capacity=req.rider_capacity))
            await ping_rider_location(rid, base_lat + (i % 10) * 0.002, base_lng + (i // 10) * 0.002)
            riders.append({"id": rid, "token": create_token(rid, "rider", req.rider_capacity), "capacity": req.rider_capacity})
        for _ in range(req.restaurants):
            cid = f"rest_{uuid.uuid4().hex[:8]}"
            db.add(Actor(id=cid, role="restaurant", capacity=1))
            restaurants.append({"id": cid, "token": create_token(cid, "restaurant")})
        for _ in range(req.customers):
            uid = f"cust_{uuid.uuid4().hex[:8]}"
            db.add(Actor(id=uid, role="customer", capacity=1))
            customers.append({"id": uid, "token": create_token(uid, "customer")})
        await db.commit()
    return {"riders": riders, "restaurants": restaurants, "customers": customers}


@app.post("/api/orders", status_code=201)
async def create_order(
    req: CreateOrderReq,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    user: dict = Depends(require_roles("customer", "admin")),
):
    if not idempotency_key:
        raise api_error(400, "MISSING_IDEMPOTENCY_KEY", "Idempotency-Key header is required")
    async with SessionLocal() as db:
        existing = await db.get(IdempotencyRecord, idempotency_key)
        if existing:
            return json.loads(existing.response_json)
        order = Order(
            id=f"ord_{uuid.uuid4().hex[:12]}",
            customer_id=user["sub"],
            restaurant_id=req.restaurant_id,
            status="PLACED",
            payment_status="PENDING",
            total=req.total,
            pickup_lat=req.pickup_lat,
            pickup_lng=req.pickup_lng,
            dropoff_lat=req.dropoff_lat,
            dropoff_lng=req.dropoff_lng,
        )
        body = {"id": order.id, "status": order.status, "payment_status": order.payment_status, "total": order.total}
        db.add(order)
        db.add(IdempotencyRecord(key=idempotency_key, order_id=order.id, response_json=json.dumps(body)))
        await db.commit()
        return body


@app.get("/api/orders/{order_id}")
async def get_order(order_id: str, user: dict = Depends(get_current_user)):
    async with SessionLocal() as db:
        order = await db.get(Order, order_id)
        if not order:
            raise api_error(404, "NOT_FOUND", "Order not found")
        return {
            "id": order.id,
            "status": order.status,
            "payment_status": order.payment_status,
            "rider_id": order.rider_id,
            "total": order.total,
        }


@app.post("/api/orders/{order_id}/status")
async def update_order_status(
    order_id: str,
    req: StatusReq,
    user: dict = Depends(require_roles("restaurant", "rider", "admin")),
):
    async with SessionLocal() as db:
        order = await db.get(Order, order_id)
        if not order:
            raise api_error(404, "NOT_FOUND", "Order not found")
        if req.status == "ACCEPTED" and order.payment_status != "PAID":
            raise api_error(409, "PAYMENT_REQUIRED", "Order cannot be ACCEPTED before payment succeeds")
        if req.status not in ALLOWED_TRANSITIONS.get(order.status, set()):
            raise api_error(409, "INVALID_TRANSITION", f"Cannot move {order.status} -> {req.status}")
        order.status = req.status
        await db.commit()
        await redis_client.publish(f"order_events:{order.id}", json.dumps({"type": "status", "status": order.status}))
        if req.status == "READY":
            await dispatch_queue.put(order.id)
        return {"id": order.id, "status": order.status, "total": order.total}


@app.post("/api/riders/{rider_id}/location")
async def update_rider_location(
    rider_id: str,
    req: LocationReq,
    user: dict = Depends(require_roles("rider", "admin")),
):
    await ping_rider_location(rider_id, req.lat, req.lng)
    await redis_client.publish(f"rider_loc:{rider_id}", json.dumps({"lat": req.lat, "lng": req.lng}))
    return {"rider_id": rider_id, "lat": req.lat, "lng": req.lng, "online": True}


@app.get("/api/riders/{rider_id}/offers")
async def get_offers(rider_id: str, user: dict = Depends(require_roles("rider", "admin"))):
    return {"offers": await list_rider_offers(rider_id)}


@app.post("/api/riders/{rider_id}/offers/{offer_id}/accept")
async def accept_offer(
    rider_id: str,
    offer_id: str,
    order_id: str = Query(...),
    user: dict = Depends(require_roles("rider", "admin")),
):
    async with SessionLocal() as db:
        actor = await db.get(Actor, rider_id)
        capacity = actor.capacity if actor else 2
        ok, reason = await atomic_accept_offer(offer_id, order_id, rider_id, capacity)
        if not ok:
            raise api_error(409, "OFFER_REJECTED", reason)
        stmt = (
            update(Order)
            .where(Order.id == order_id, Order.rider_id.is_(None))
            .values(rider_id=rider_id)
        )
        res = await db.execute(stmt)
        await db.commit()
        if res.rowcount == 0:
            raise api_error(409, "ALREADY_ASSIGNED", "Order already assigned")
        await redis_client.publish(f"order_events:{order_id}", json.dumps({"type": "assigned", "rider_id": rider_id}))
        return {"order_id": order_id, "rider_id": rider_id, "status": "ASSIGNED"}


@app.post("/api/payments/webhook")
async def payment_webhook(request: Request, x_signature: str | None = Header(default=None, alias="X-Signature")):
    raw_body = await request.body()
    verify_webhook_signature(raw_body, x_signature)
    event = json.loads(raw_body.decode("utf-8"))
    event_id = event["id"]
    order_id = event["data"]["order_id"]

    async with SessionLocal() as db:
        if await db.get(WebhookEvent, event_id):
            return {"status": "duplicate_ignored", "event_id": event_id}
        order = await db.get(Order, order_id)
        if not order:
            raise api_error(404, "NOT_FOUND", "Order not found")
        if event.get("type") == "payment.succeeded":
            order.payment_status = "PAID"
        db.add(WebhookEvent(event_id=event_id, order_id=order_id))
        await db.commit()
    return {"status": "processed", "event_id": event_id}


@app.get("/api/orders/{order_id}/track")
async def track_order(order_id: str):
    async def event_stream():
        pubsub = redis_client.pubsub()
        await pubsub.subscribe(f"order_events:{order_id}")
        try:
            async with SessionLocal() as db:
                order = await db.get(Order, order_id)
                if order:
                    loc = await get_rider_location(order.rider_id) if order.rider_id else None
                    eta = int((haversine_km(loc["lat"], loc["lng"], order.dropoff_lat, order.dropoff_lng) / 22.0) * 3600) if loc else None
                    yield f"data: {json.dumps({'status': order.status, 'rider_id': order.rider_id, 'location': loc, 'eta_seconds': eta})}\n\n"
            async for msg in pubsub.listen():
                if msg["type"] == "message":
                    yield f"data: {msg['data']}\n\n"
        finally:
            await pubsub.unsubscribe(f"order_events:{order_id}")
            await pubsub.aclose()

    return StreamingResponse(event_stream(), media_type="text/event-stream")


@app.post("/api/support/ask")
async def support_ask(req: SupportReq, user: dict = Depends(get_current_user)):
    async with SessionLocal() as db:
        order = await db.get(Order, req.order_id)
        return await answer_support_question(order, req.question)
