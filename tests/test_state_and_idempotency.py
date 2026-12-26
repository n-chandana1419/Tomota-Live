import asyncio
import json
import pytest
from httpx import AsyncClient
from app.security import sign_webhook_payload


async def _pay(client: AsyncClient, order_id: str, amount: float = 250.0, event_id: str = "evt_pay"):
    body = json.dumps({"id": event_id, "type": "payment.succeeded", "data": {"order_id": order_id, "amount": amount}}).encode()
    sig = sign_webhook_payload(body)
    return await client.post("/api/payments/webhook", headers={"X-Signature": sig, "Content-Type": "application/json"}, content=body)


@pytest.mark.asyncio
async def test_idempotency_replay_conflict_and_race(client: AsyncClient, actors: dict):
    cust_tok = actors["customers"][0]["token"]
    rest_id = actors["restaurants"][0]["id"]
    payload = {"restaurant_id": rest_id, "total": 300.0}

    # Missing Idempotency-Key rejected
    missing = await client.post("/api/orders", headers={"Authorization": f"Bearer {cust_tok}"}, json=payload)
    assert missing.status_code == 400
    assert missing.json()["error"]["code"] == "MISSING_IDEMPOTENCY_KEY"

    # Concurrent burst of 10 identical requests creates EXACTLY 1 order
    responses = await asyncio.gather(
        *[
            client.post(
                "/api/orders",
                headers={"Authorization": f"Bearer {cust_tok}", "Idempotency-Key": "race-key-1"},
                json=payload,
            )
            for _ in range(10)
        ]
    )
    order_ids = {r.json()["id"] for r in responses}
    assert len(order_ids) == 1
    assert any(r.status_code == 201 for r in responses)
    assert any(r.headers.get("X-Idempotent-Replay") == "true" for r in responses)

    # Same key with DIFFERENT payload rejected with 409
    mismatch = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust_tok}", "Idempotency-Key": "race-key-1"},
        json={"restaurant_id": rest_id, "total": 999.0},
    )
    assert mismatch.status_code == 409
    assert mismatch.json()["error"]["code"] == "IDEMPOTENCY_KEY_CONFLICT"


@pytest.mark.asyncio
async def test_state_machine_illegal_transitions_and_audit(client: AsyncClient, actors: dict):
    cust_tok = actors["customers"][0]["token"]
    rest_tok = actors["restaurants"][0]["token"]
    rest_id = actors["restaurants"][0]["id"]
    admin_tok = actors["admin"]["token"]

    o = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust_tok}", "Idempotency-Key": "sm-1"},
            json={"restaurant_id": rest_id, "total": 250.0},
        )
    ).json()
    oid = o["id"]

    # Cannot ACCEPT unpaid order
    unpaid = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rest_tok}"},
        json={"status": "ACCEPTED"},
    )
    assert unpaid.status_code == 409
    assert unpaid.json()["error"]["code"] == "PAYMENT_REQUIRED"

    # Cannot skip PLACED -> DELIVERED
    skip = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {admin_tok}"},
        json={"status": "DELIVERED"},
    )
    assert skip.status_code == 409
    assert skip.json()["error"]["code"] == "INVALID_TRANSITION"

    # Pay and walk valid states up to READY
    assert (await _pay(client, oid, 250.0, "evt_sm_1")).status_code == 200
    assert (await client.post(f"/api/orders/{oid}/status", headers={"Authorization": f"Bearer {rest_tok}"}, json={"status": "ACCEPTED"})).status_code == 200
    assert (await client.post(f"/api/orders/{oid}/status", headers={"Authorization": f"Bearer {rest_tok}"}, json={"status": "READY"})).status_code == 200

    # Cannot PICKED_UP before rider is assigned
    no_rider = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {admin_tok}"},
        json={"status": "PICKED_UP"},
    )
    assert no_rider.status_code == 409
    assert no_rider.json()["error"]["code"] == "NO_RIDER_ASSIGNED"

    # Customer cannot cancel READY order
    bad_cancel = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {cust_tok}"},
        json={"status": "CANCELLED"},
    )
    assert bad_cancel.status_code == 409

    # Audit events logged
    ev = await client.get(f"/api/orders/{oid}/events", headers={"Authorization": f"Bearer {admin_tok}"})
    assert ev.status_code == 200
    event_types = [e["event_type"] for e in ev.json()["events"]]
    assert "ORDER_CREATED" in event_types
    assert "PAYMENT_WEBHOOK" in event_types
    assert event_types.count("STATUS_CHANGED") == 2
