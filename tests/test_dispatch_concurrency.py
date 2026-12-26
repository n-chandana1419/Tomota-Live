import asyncio
import json
import pytest
from httpx import AsyncClient
from app.security import sign_webhook_payload
from app.store import get_store


async def _create_ready_order(client: AsyncClient, cust_tok: str, rest_tok: str, rest_id: str, key: str) -> str:
    o = (
        await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust_tok}", "Idempotency-Key": key},
            json={"restaurant_id": rest_id, "total": 200.0},
        )
    ).json()
    oid = o["id"]
    body = json.dumps({"id": f"evt_{key}", "type": "payment.succeeded", "data": {"order_id": oid, "amount": 200.0}}).encode()
    await client.post("/api/payments/webhook", headers={"X-Signature": sign_webhook_payload(body), "Content-Type": "application/json"}, content=body)
    await client.post(f"/api/orders/{oid}/status", headers={"Authorization": f"Bearer {rest_tok}"}, json={"status": "ACCEPTED"})
    await client.post(f"/api/orders/{oid}/status", headers={"Authorization": f"Bearer {rest_tok}"}, json={"status": "READY"})
    return oid


@pytest.mark.asyncio
async def test_atomic_double_accept_zero_duplicates(client: AsyncClient, actors: dict):
    store = get_store()
    cust_tok = actors["customers"][0]["token"]
    rest_tok = actors["restaurants"][0]["token"]
    rest_id = actors["restaurants"][0]["id"]
    r1, r2 = actors["riders"][0], actors["riders"][1]

    oid = await _create_ready_order(client, cust_tok, rest_tok, rest_id, "race-oid-1")
    # Create two competing offers for the SAME order to two DIFFERENT riders
    await store.create_offer("off_r1", oid, r1["id"], ttl_seconds=10)
    await store.create_offer("off_r2", oid, r2["id"], ttl_seconds=10)

    # Both riders race to accept simultaneously!
    res1, res2 = await asyncio.gather(
        client.post(f"/api/riders/{r1['id']}/offers/off_r1/accept", params={"order_id": oid}, headers={"Authorization": f"Bearer {r1['token']}"}),
        client.post(f"/api/riders/{r2['id']}/offers/off_r2/accept", params={"order_id": oid}, headers={"Authorization": f"Bearer {r2['token']}"}),
    )
    statuses = sorted([res1.status_code, res2.status_code])
    assert statuses == [200, 409]

    summary = (await client.get("/api/eval/summary")).json()
    assert summary["double_assignment_count"] == 0
    assert summary["assigned_orders"] == 1


@pytest.mark.asyncio
async def test_rider_capacity_enforcement_and_release(client: AsyncClient, actors: dict):
    store = get_store()
    cust_tok = actors["customers"][0]["token"]
    rest_tok = actors["restaurants"][0]["token"]
    rest_id = actors["restaurants"][0]["id"]
    r1 = actors["riders"][0]  # capacity = 2

    oids = [await _create_ready_order(client, cust_tok, rest_tok, rest_id, f"cap-{i}") for i in range(3)]
    for i, oid in enumerate(oids):
        await store.create_offer(f"off_cap_{i}", oid, r1["id"], ttl_seconds=15)

    a0 = await client.post(f"/api/riders/{r1['id']}/offers/off_cap_0/accept", params={"order_id": oids[0]}, headers={"Authorization": f"Bearer {r1['token']}"})
    a1 = await client.post(f"/api/riders/{r1['id']}/offers/off_cap_1/accept", params={"order_id": oids[1]}, headers={"Authorization": f"Bearer {r1['token']}"})
    a2 = await client.post(f"/api/riders/{r1['id']}/offers/off_cap_2/accept", params={"order_id": oids[2]}, headers={"Authorization": f"Bearer {r1['token']}"})

    assert a0.status_code == 200
    assert a1.status_code == 200
    assert a2.status_code == 409
    assert a2.json()["error"]["message"] == "CAPACITY_EXCEEDED"

    # Delivering order 0 frees a slot so order 2 can now be accepted!
    await client.post(f"/api/orders/{oids[0]}/status", headers={"Authorization": f"Bearer {r1['token']}"}, json={"status": "PICKED_UP"})
    await client.post(f"/api/orders/{oids[0]}/status", headers={"Authorization": f"Bearer {r1['token']}"}, json={"status": "DELIVERED"})
    assert await store.get_rider_load(r1["id"]) == 1

    a2_retry = await client.post(f"/api/riders/{r1['id']}/offers/off_cap_2/accept", params={"order_id": oids[2]}, headers={"Authorization": f"Bearer {r1['token']}"})
    assert a2_retry.status_code == 200


@pytest.mark.asyncio
async def test_offer_reject_works(client: AsyncClient, actors: dict):
    store = get_store()
    r1 = actors["riders"][0]
    await store.create_offer("off_rej_1", "ord_fake", r1["id"], ttl_seconds=10)
    rej = await client.post(f"/api/riders/{r1['id']}/offers/off_rej_1/reject", headers={"Authorization": f"Bearer {r1['token']}"})
    assert rej.status_code == 200
    assert rej.json()["status"] == "REJECTED"
    offers = await client.get(f"/api/riders/{r1['id']}/offers", headers={"Authorization": f"Bearer {r1['token']}"})
    assert offers.json()["offers"] == []


@pytest.mark.asyncio
async def test_contract_accept_offer_without_order_id_query_param(client: AsyncClient, actors: dict):
    store = get_store()
    cust_tok = actors["customers"][0]["token"]
    rest_tok = actors["restaurants"][0]["token"]
    rest_id = actors["restaurants"][0]["id"]
    r1 = actors["riders"][0]

    oid = await _create_ready_order(client, cust_tok, rest_tok, rest_id, "no-qid-1")
    await store.create_offer("off_no_qid", oid, r1["id"], ttl_seconds=30)

    # Exact required contract shape: POST /api/riders/:id/offers/:offerId/accept (NO query string)
    acc = await client.post(
        f"/api/riders/{r1['id']}/offers/off_no_qid/accept",
        headers={"Authorization": f"Bearer {r1['token']}"},
    )
    assert acc.status_code == 200
    assert acc.json()["order_id"] == oid
    assert acc.json()["rider_id"] == r1["id"]

    # Verify exact test hook shapes for eval/actors
    assert {"id", "token", "capacity"}.issubset(actors["riders"][0].keys())
    assert {"id", "token"}.issubset(actors["restaurants"][0].keys())
    assert {"id", "token"}.issubset(actors["customers"][0].keys())
