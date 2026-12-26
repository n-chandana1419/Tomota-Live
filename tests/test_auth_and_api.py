import time
import jwt
import pytest
from httpx import AsyncClient
from app.config import settings


@pytest.mark.asyncio
async def test_health_ready_metrics(client: AsyncClient):
    h = await client.get("/healthz")
    assert h.status_code == 200
    assert h.json()["status"] == "ok"
    assert "X-Request-Id" in h.headers

    r = await client.get("/readyz")
    assert r.status_code == 200
    assert r.json()["db"] is True
    assert r.json()["store"] is True

    m = await client.get("/metrics")
    assert m.status_code == 200
    assert "tomato_dispatch_orders_enqueued" in m.text


@pytest.mark.asyncio
async def test_register_login_and_me(client: AsyncClient):
    reg = await client.post(
        "/api/auth/register",
        json={"email": "alice@example.com", "password": "strongpassword1", "name": "Alice", "role": "customer"},
    )
    assert reg.status_code == 201
    tok = reg.json()["access_token"]
    assert reg.json()["role"] == "customer"

    dup = await client.post(
        "/api/auth/register",
        json={"email": "alice@example.com", "password": "strongpassword1", "role": "customer"},
    )
    assert dup.status_code == 409
    assert dup.json()["error"]["code"] == "EMAIL_EXISTS"

    bad = await client.post("/api/auth/login", json={"email": "alice@example.com", "password": "wrong"})
    assert bad.status_code == 401

    ok = await client.post("/api/auth/login", json={"email": "alice@example.com", "password": "strongpassword1"})
    assert ok.status_code == 200

    me = await client.get("/api/auth/me", headers={"Authorization": f"Bearer {tok}"})
    assert me.status_code == 200
    assert me.json()["role"] == "customer"


@pytest.mark.asyncio
async def test_auth_missing_invalid_expired_and_rbac(client: AsyncClient, actors: dict):
    # Missing bearer token
    r1 = await client.get("/api/orders")
    assert r1.status_code == 401
    assert r1.json()["error"]["code"] == "UNAUTHORIZED"

    # Invalid bearer token
    r2 = await client.get("/api/orders", headers={"Authorization": "Bearer not-a-jwt"})
    assert r2.status_code == 401
    assert r2.json()["error"]["code"] == "INVALID_TOKEN"

    # Expired token
    expired = jwt.encode(
        {"sub": "u1", "role": "customer", "exp": int(time.time()) - 10},
        settings.jwt_secret,
        algorithm="HS256",
    )
    r3 = await client.get("/api/orders", headers={"Authorization": f"Bearer {expired}"})
    assert r3.status_code == 401
    assert r3.json()["error"]["code"] == "TOKEN_EXPIRED"

    # Rider cannot create an order
    rider_tok = actors["riders"][0]["token"]
    r4 = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {rider_tok}", "Idempotency-Key": "k-rbac"},
        json={"restaurant_id": actors["restaurants"][0]["id"], "total": 100},
    )
    assert r4.status_code == 403
    assert r4.json()["error"]["code"] == "FORBIDDEN"


@pytest.mark.asyncio
async def test_ownership_isolation_and_validation(client: AsyncClient, actors: dict):
    c1, c2 = actors["customers"][0], actors["customers"][1]
    rest1 = actors["restaurants"][0]
    r1, r2 = actors["riders"][0], actors["riders"][1]

    # Validation error envelope on negative total & bad latitude
    bad_val = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {c1['token']}", "Idempotency-Key": "bad-val"},
        json={"restaurant_id": rest1["id"], "total": -10, "pickup_lat": 120.0},
    )
    assert bad_val.status_code == 422
    assert bad_val.json()["error"]["code"] == "VALIDATION_ERROR"

    # Customer 1 creates order
    created = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {c1['token']}", "Idempotency-Key": "own-1"},
        json={"restaurant_id": rest1["id"], "total": 250.0},
    )
    assert created.status_code == 201
    oid = created.json()["id"]

    # Customer 2 CANNOT read Customer 1's order
    forbidden = await client.get(f"/api/orders/{oid}", headers={"Authorization": f"Bearer {c2['token']}"})
    assert forbidden.status_code == 403

    # Rider 1 CANNOT update Rider 2's location
    spoof = await client.post(
        f"/api/riders/{r2['id']}/location",
        headers={"Authorization": f"Bearer {r1['token']}"},
        json={"lat": 17.44, "lng": 78.39},
    )
    assert spoof.status_code == 403
