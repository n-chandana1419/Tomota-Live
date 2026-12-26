import json
import pytest
from httpx import AsyncClient
from app.config import settings
from app.pricing import compute_surge_snapshot, evaluate_batch_compatibility
from app.rate_limit import rate_limiter
from app.security import sign_webhook_payload
from app.store import get_store


async def _make_ready_order(
    client: AsyncClient,
    cust_tok: str,
    rest_tok: str,
    rest_id: str,
    key: str,
    pickup: tuple[float, float],
    dropoff: tuple[float, float],
) -> str:
    o = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust_tok}", "Idempotency-Key": key},
            json={
                "restaurant_id": rest_id,
                "total": 250.0,
                "pickup_lat": pickup[0],
                "pickup_lng": pickup[1],
                "dropoff_lat": dropoff[0],
                "dropoff_lng": dropoff[1],
            },
        )
    ).json()
    oid = o["id"]
    body = json.dumps({"id": f"evt_{key}", "type": "payment.succeeded", "data": {"order_id": oid, "amount": 250.0}}).encode()
    await client.post("/api/payments/webhook", headers={"X-Signature": sign_webhook_payload(body)}, content=body)
    await client.post(f"/api/orders/{oid}/status", headers={"Authorization": f"Bearer {rest_tok}"}, json={"status": "ACCEPTED"})
    await client.post(f"/api/orders/{oid}/status", headers={"Authorization": f"Bearer {rest_tok}"}, json={"status": "READY"})
    return oid


def test_batch_compatibility_pairs_same_corridor_and_rejects_opposite():
    o1 = {"id": "o1", "pickup_lat": 17.4486, "pickup_lng": 78.3908, "dropoff_lat": 17.4386, "dropoff_lng": 78.3908}
    o_same = {"id": "o2", "pickup_lat": 17.4495, "pickup_lng": 78.3912, "dropoff_lat": 17.4375, "dropoff_lng": 78.3915}
    o_opposite = {"id": "o3", "pickup_lat": 17.4490, "pickup_lng": 78.3910, "dropoff_lat": 17.4900, "dropoff_lng": 78.3910}

    good = evaluate_batch_compatibility(o1, o_same)
    assert good["compatible"] is True
    assert good["route_similarity"] > 0.8
    assert good["distance_saved_km"] > 0
    assert len(good["dropoff_sequence"]) == 2

    bad = evaluate_batch_compatibility(o1, o_opposite)
    assert bad["compatible"] is False
    assert bad["route_similarity"] < 0


@pytest.mark.asyncio
async def test_batch_candidates_and_optimized_rider_route(client: AsyncClient, actors: dict):
    store = get_store()
    cust_tok = actors["customers"][0]["token"]
    rest_tok = actors["restaurants"][0]["token"]
    rest_id = actors["restaurants"][0]["id"]
    admin_tok = actors["admin"]["token"]
    r1 = actors["riders"][0]

    # Order 1 heading south
    o1 = await _make_ready_order(client, cust_tok, rest_tok, rest_id, "batch-1", (17.4486, 78.3908), (17.4386, 78.3908))
    # Order 2 nearby pickup, also heading south -> batch compatible!
    o2 = await _make_ready_order(client, cust_tok, rest_tok, rest_id, "batch-2", (17.4494, 78.3912), (17.4375, 78.3914))

    await store.create_offer("off_b1", o1, r1["id"], ttl_seconds=30)
    a1 = await client.post(f"/api/riders/{r1['id']}/offers/off_b1/accept", headers={"Authorization": f"Bearer {r1['token']}"})
    assert a1.status_code == 200
    assert a1.json()["batched"] is False

    # Check batch candidates endpoint flags r1 as compatible for o2
    bc = await client.get(f"/api/dispatch/batch-candidates/{o2}", headers={"Authorization": f"Bearer {admin_tok}"})
    assert bc.status_code == 200
    assert any(c["rider_id"] == r1["id"] and c["compatible"] is True for c in bc.json()["candidates"])

    # Assign o2 to r1 -> batched=True & multi-stop route has 4 stops (2 pickups + 2 dropoffs)
    await store.create_offer("off_b2", o2, r1["id"], ttl_seconds=30)
    a2 = await client.post(f"/api/riders/{r1['id']}/offers/off_b2/accept", headers={"Authorization": f"Bearer {r1['token']}"})
    assert a2.status_code == 200
    assert a2.json()["batched"] is True
    assert a2.json()["active_order_count"] == 2

    route = await client.get(f"/api/riders/{r1['id']}/route", headers={"Authorization": f"Bearer {r1['token']}"})
    assert route.status_code == 200
    assert route.json()["batched"] is True
    assert route.json()["order_count"] == 2
    assert len(route.json()["stops"]) == 4


@pytest.mark.asyncio
async def test_surge_pricing_and_endpoint(client: AsyncClient, actors: dict):
    assert compute_surge_snapshot(1, 5)["surge_level"] == "NORMAL"
    assert compute_surge_snapshot(1, 5)["surge_multiplier"] == 1.0
    assert compute_surge_snapshot(10, 5)["surge_level"] == "SURGE"
    assert compute_surge_snapshot(10, 5)["batching_preferred"] is True
    assert compute_surge_snapshot(20, 2)["surge_multiplier"] <= settings.surge_max_multiplier

    res = await client.get("/api/dispatch/surge", params={"lat": 17.4486, "lng": 78.3908})
    assert res.status_code == 200
    assert "surge_multiplier" in res.json()
    assert "surge_level" in res.json()
    assert "demand_supply_ratio" in res.json()


@pytest.mark.asyncio
async def test_rate_limiting_headers_and_429(client: AsyncClient, monkeypatch):
    rate_limiter.reset()
    monkeypatch.setattr(settings, "rate_limit_auth_per_min", 3)

    statuses = []
    for i in range(4):
        r = await client.post("/api/auth/login", json={"email": f"u{i}@example.com", "password": "wrong"})
        statuses.append(r.status_code)
        assert "X-RateLimit-Limit" in r.headers
        if i < 3:
            assert r.status_code == 401
        else:
            assert r.status_code == 429
            assert r.json()["error"]["code"] == "RATE_LIMITED"
            assert "Retry-After" in r.headers
    assert statuses == [401, 401, 401, 429]
