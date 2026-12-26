import asyncio
import json
import time
import pytest
from httpx import AsyncClient
from app.security import sign_webhook_payload


@pytest.mark.asyncio
async def test_webhook_forged_stale_future_tampered_and_replay(client: AsyncClient, actors: dict):
    cust_tok = actors["customers"][0]["token"]
    rest_id = actors["restaurants"][0]["id"]
    o = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust_tok}", "Idempotency-Key": "wh-1"},
            json={"restaurant_id": rest_id, "total": 450.0},
        )
    ).json()
    oid = o["id"]

    payload = json.dumps({"id": "evt_ok_1", "type": "payment.succeeded", "data": {"order_id": oid, "amount": 450.0}}).encode()

    # Missing signature -> 401
    r_miss = await client.post("/api/payments/webhook", content=payload)
    assert r_miss.status_code == 401
    assert r_miss.json()["error"]["code"] == "MISSING_SIGNATURE"

    # Malformed signature -> 401
    r_fmt = await client.post("/api/payments/webhook", headers={"X-Signature": "bad-header"}, content=payload)
    assert r_fmt.status_code == 401
    assert r_fmt.json()["error"]["code"] == "BAD_SIGNATURE_FORMAT"

    # Forged signature (wrong secret) -> 401
    r_forged = await client.post(
        "/api/payments/webhook",
        headers={"X-Signature": sign_webhook_payload(payload, secret="wrong-secret")},
        content=payload,
    )
    assert r_forged.status_code == 401
    assert r_forged.json()["error"]["code"] == "INVALID_SIGNATURE"

    # Stale timestamp (-10 min) -> 401
    r_stale = await client.post(
        "/api/payments/webhook",
        headers={"X-Signature": sign_webhook_payload(payload, timestamp=int(time.time()) - 600)},
        content=payload,
    )
    assert r_stale.status_code == 401
    assert r_stale.json()["error"]["code"] == "STALE_WEBHOOK"

    # Future timestamp (+10 min) -> 401
    r_future = await client.post(
        "/api/payments/webhook",
        headers={"X-Signature": sign_webhook_payload(payload, timestamp=int(time.time()) + 600)},
        content=payload,
    )
    assert r_future.status_code == 401
    assert r_future.json()["error"]["code"] == "FUTURE_WEBHOOK"

    # Tampered amount (₹1 instead of ₹450) -> 422
    tampered = json.dumps({"id": "evt_tamper", "type": "payment.succeeded", "data": {"order_id": oid, "amount": 1.0}}).encode()
    r_tamp = await client.post("/api/payments/webhook", headers={"X-Signature": sign_webhook_payload(tampered)}, content=tampered)
    assert r_tamp.status_code == 422
    assert r_tamp.json()["error"]["code"] == "AMOUNT_MISMATCH"

    # Concurrent valid + replayed webhook burst -> EXACTLY 1 processed (200), rest 409 REPLAYED_WEBHOOK
    sig = sign_webhook_payload(payload)
    burst = await asyncio.gather(
        *[client.post("/api/payments/webhook", headers={"X-Signature": sig}, content=payload) for _ in range(6)]
    )
    codes = sorted(r.status_code for r in burst)
    assert codes == [200, 409, 409, 409, 409, 409]
    assert any(r.json().get("status") == "duplicate_ignored" for r in burst if r.status_code == 409)
