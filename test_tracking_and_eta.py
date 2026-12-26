import json
import pytest
from httpx import AsyncClient
from app.db import Order
from app.eta import compute_eta
from app.security import sign_webhook_payload
from app.store import get_store


def test_eta_progression_is_sensible():
    order = Order(
        id="ord_eta",
        customer_id="c1",
        restaurant_id="r1",
        status="PLACED",
        total=200.0,
        pickup_lat=17.4486,
        pickup_lng=78.3908,
        dropoff_lat=17.4286,
        dropoff_lng=78.3908,
    )
    e_placed = compute_eta(order, None)
    assert e_placed["eta_seconds"] > 600
    assert e_placed["eta_confidence"] == "low"

    order.status = "PICKED_UP"
    order.rider_id = "rider_1"
    # Far from dropoff (~2.2 km)
    e_far = compute_eta(order, {"lat": 17.4486, "lng": 78.3908, "speed_kmh": 24.0, "online": True})
    # Closer to dropoff (~0.5 km)
    e_near = compute_eta(order, {"lat": 17.4330, "lng": 78.3908, "speed_kmh": 24.0, "online": True})
    # Arrived
    e_arriving = compute_eta(order, {"lat": 17.4286, "lng": 78.3908, "speed_kmh": 24.0, "online": True})

    assert e_far["eta_seconds"] > e_near["eta_seconds"] > e_arriving["eta_seconds"]
    assert e_far["eta_confidence"] == "high"
    assert e_arriving["stage"] == "ARRIVING"

    order.status = "DELIVERED"
    e_done = compute_eta(order, None)
    assert e_done["eta_seconds"] == 0
    assert e_done["distance_remaining_km"] == 0.0


@pytest.mark.asyncio
async def test_sse_tracking_stream_emits_snapshot_and_updates(client: AsyncClient, actors: dict):
    cust_tok = actors["customers"][0]["token"]
    rest_tok = actors["restaurants"][0]["token"]
    rest_id = actors["restaurants"][0]["id"]
    admin_tok = actors["admin"]["token"]

    o = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust_tok}", "Idempotency-Key": "sse-1"},
            json={"restaurant_id": rest_id, "total": 220.0},
        )
    ).json()
    oid = o["id"]

    # First check initial snapshot & stream ends after CANCELLED
    body = json.dumps({"id": "evt_sse_1", "type": "payment.succeeded", "data": {"order_id": oid, "amount": 220.0}}).encode()
    await client.post("/api/payments/webhook", headers={"X-Signature": sign_webhook_payload(body), "Content-Type": "application/json"}, content=body)
    await client.post(f"/api/orders/{oid}/status", headers={"Authorization": f"Bearer {rest_tok}"}, json={"status": "CANCELLED"})

    async with client.stream("GET", f"/api/orders/{oid}/track", params={"token": admin_tok}) as resp:
        assert resp.status_code == 200
        lines = []
        async for line in resp.aiter_lines():
            if line.startswith("data: "):
                lines.append(json.loads(line[6:]))
        assert len(lines) >= 1
        assert lines[0]["type"] == "snapshot"
        assert lines[0]["status"] == "CANCELLED"
        assert lines[0]["eta_seconds"] is None

    # Wrong customer cannot track someone else's order
    c2_tok = actors["customers"][1]["token"]
    forbid = await client.get(f"/api/orders/{oid}/track", params={"token": c2_tok})
    assert forbid.status_code == 403
